package scrape

import (
	"fmt"
	"io"
	"math"
	"sync"
	"sync/atomic"

	"github.com/kubecost/events"
	"github.com/opencost/opencost/core/pkg/log"
	"github.com/opencost/opencost/modules/collector-source/pkg/event"
	"github.com/opencost/opencost/modules/collector-source/pkg/metric"
	"github.com/opencost/opencost/modules/collector-source/pkg/scrape/parser"
	"github.com/opencost/opencost/modules/collector-source/pkg/scrape/target"
)

// UpdateEnricher optionally batch transforms entire set of updates before they returned from
// Scrape().
type UpdateEnricher func(update []metric.Update)

// maxTargetReplyBytes limits one reply from a target that is found by pod labels: any pod with those labels decides what
// is sent, and the whole reply is parsed in memory. Each of these exporters reports on one node, so 4 MiB should be
// enough, but it is an estimate, not a measured reply size. Parsed records can take many times the reply's size.
const maxTargetReplyBytes int64 = 4 << 20

// limitedReply passes through at most left bytes of a reply. It ends the stream early, and records why, if the reply goes
// on past that or a read fails. Both are reported as io.EOF, because the parser's lexer only stops at io.EOF: after any
// other error it reads again, and collects each error without limit.
type limitedReply struct {
	reader   io.Reader
	left     int64
	exceeded bool
	readErr  error // the first read error that is not io.EOF
}

func (r *limitedReply) Read(p []byte) (int, error) {
	if r.exceeded || r.readErr != nil {
		return 0, io.EOF
	}
	if r.left > 0 {
		n, err := r.reader.Read(p[:min(int64(len(p)), r.left)])
		r.left -= int64(n)
		return n, r.endOnError(err)
	}

	// The limit is used up, and only one more byte shows that the reply is larger than it.
	var next [1]byte
	n, err := r.reader.Read(next[:])
	if n > 0 {
		r.exceeded = true
		return 0, io.EOF
	}
	return 0, r.endOnError(err)
}

func (r *limitedReply) endOnError(err error) error {
	// Compared with != because the lexer does the same, so a wrapped io.EOF would not stop it either.
	if err == nil || err == io.EOF {
		return err
	}
	r.readErr = err
	return io.EOF
}

// invalidSampleAction says what a scraper does with a negative, NaN or infinite value in a metric that it keeps.
type invalidSampleAction int

const (
	keepSample   invalidSampleAction = iota // pass it on like any other value
	dropSample                              // drop that sample only
	discardReply                            // discard the target's whole reply
)

type TargetScraper struct {
	name           string // identifier for the scraper
	targetProvider target.TargetProvider
	metricNames    map[string]struct{} // filter for which metrics will be processed
	includeMetrics bool                // toggle to make metrics an include or exclude list
	enrich         UpdateEnricher      // optional per-update enrichment, nil means no-op

	// A reply larger than maxReplyBytes, or one that cannot be read to its end, is discarded. 0 means neither is checked.
	maxReplyBytes   int64
	onInvalidSample invalidSampleAction
}

func newTargetScrapper(name string, provider target.TargetProvider, metricNames []string, includeMetrics bool, enrich UpdateEnricher) *TargetScraper {
	metricSet := make(map[string]struct{})
	for _, metricName := range metricNames {
		metricSet[metricName] = struct{}{}
	}
	return &TargetScraper{
		name:           name,
		targetProvider: provider,
		metricNames:    metricSet,
		includeMetrics: includeMetrics,
		enrich:         enrich,
	}
}

func (s *TargetScraper) Scrape() []metric.Update {
	targets := s.targetProvider.GetTargets()

	var errLock sync.Mutex
	var errors []error
	var invalidSamples atomic.Int64

	// discard records why nothing from a target's reply is used.
	discard := func(err error) []metric.Update {
		errLock.Lock()
		errors = append(errors, err)
		errLock.Unlock()

		log.Errorf("%s: failed to scrape target: %s", s.name, err.Error())
		return nil
	}

	var scrapeFuncs []ScrapeFunc
	for i := range targets {
		target := targets[i]

		fn := func() []metric.Update {
			var scrapeResults []metric.Update
			f, err := target.Load()
			if err != nil {
				errLock.Lock()
				errors = append(errors, err)
				errLock.Unlock()

				log.Errorf("failed to scrape target: %s", err.Error())
				return scrapeResults
			}
			if closer, ok := f.(io.ReadCloser); ok {
				defer closer.Close()
			}
			reply := f
			var limited *limitedReply
			if s.maxReplyBytes > 0 {
				limited = &limitedReply{reader: f, left: s.maxReplyBytes}
				reply = limited
			}
			results, err := parser.Parse(reply)
			// Checked before err, because a reply that was cut off usually fails to parse as well. All of it is discarded:
			// part of a set of counters gives wrong differences, while a missed scrape is tolerated.
			if limited != nil && limited.exceeded {
				return discard(fmt.Errorf("target reply is larger than %d bytes, discarded", s.maxReplyBytes))
			}
			if limited != nil && limited.readErr != nil {
				return discard(fmt.Errorf("failed to read target reply, discarded: %w", limited.readErr))
			}
			if err != nil {
				errLock.Lock()
				errors = append(errors, err)
				errLock.Unlock()

				log.Errorf("failed to parse target: %s", err.Error())
				return scrapeResults
			}
			for _, result := range results {
				// filter metrics to be processed by name
				if _, ok := s.metricNames[result.Name]; ok != s.includeMetrics {
					continue
				}
				if v := result.Value; s.onInvalidSample != keepSample && (math.IsNaN(v) || math.IsInf(v, 0) || v < 0) {
					if s.onInvalidSample == discardReply {
						return discard(fmt.Errorf("target reply has a negative, NaN or infinite sample, discarded"))
					}
					invalidSamples.Add(1)
					continue
				}
				update := metric.Update{
					Name:   result.Name,
					Labels: result.Labels,
					Value:  result.Value,
				}

				scrapeResults = append(scrapeResults, update)
			}
			return scrapeResults
		}
		scrapeFuncs = append(scrapeFuncs, fn)
	}

	updates := concurrentScrape(scrapeFuncs...)

	if count := invalidSamples.Load(); count > 0 {
		// The log package limits repeats by format string, so the scraper name is part of it to give each scraper its own
		// limit. Nothing sent by a target may be added to it.
		log.DedupedWarningf(5, s.name+": dropped %d negative, NaN or infinite samples", count)
	}

	if s.enrich != nil {
		s.enrich(updates)
	}

	// dispatch a scrape event for this specific scrape
	events.Dispatch(event.ScrapeEvent{
		ScraperName: s.name,
		Targets:     len(targets),
		Errors:      errors,
	})

	return updates
}
