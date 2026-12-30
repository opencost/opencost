package metric

import (
	"bytes"
	"compress/gzip"
	"fmt"
	"io"
	"path"
	"runtime"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/opencost/opencost/core/pkg/exporter"
	"github.com/opencost/opencost/core/pkg/exporter/pathing"
	"github.com/opencost/opencost/core/pkg/log"
	"github.com/opencost/opencost/core/pkg/storage"
	"github.com/opencost/opencost/core/pkg/util/json"
	"github.com/opencost/opencost/core/pkg/util/worker"
	"github.com/opencost/opencost/modules/collector-source/pkg/util"
)

const CollectorEventName = "collector"

// walVersionMetric is an entry added to each saved update set, whose value is the walVersion it was
// saved with. Update sets without it were saved before walVersion 1. It is an ordinary update, rather
// than a new codec version, so that earlier releases can still read the files after a rollback.
const walVersionMetric = "wal_version"

// walVersion 1 added PodResourcesReserved.
const walVersion = 1

type fileInfo struct {
	name      string
	timestamp time.Time
	ext       string
}

type Walinator struct {
	storage         storage.Storage
	paths           pathing.StoragePathFormatter[time.Time]
	exporter        exporter.EventExporter[UpdateSet]
	limitResolution *util.Resolution
	updater         Updater
	restoreWorkers  int
}

// maxDefaultRestoreWorkers caps the default number of restore workers at the previous
// maximum. Each worker can hold one decoded file in memory, and a pod without a CPU limit
// sees every CPU on the node. COLLECTOR_RESTORE_WORKERS can still set a higher number.
const maxDefaultRestoreWorkers = 16

// defaultRestoreWorkers returns the number of CPUs the process can use, which follows the
// container CPU limit, capped at maxDefaultRestoreWorkers.
func defaultRestoreWorkers() int {
	return min(runtime.GOMAXPROCS(0), maxDefaultRestoreWorkers)
}

// NewWalinator creates a Walinator. restoreWorkers is the number of workers that read and
// decode WAL files in restore(); values below 1 use defaultRestoreWorkers().
func NewWalinator(
	clusterID string,
	applicationName string,
	store storage.Storage,
	resolutions []*util.Resolution,
	updater Updater,
	restoreWorkers int,
) (*Walinator, error) {
	if restoreWorkers < 1 {
		restoreWorkers = defaultRestoreWorkers()
	}

	var limitResolution *util.Resolution
	for _, resolution := range resolutions {
		if limitResolution == nil || resolution.Limit().Before(limitResolution.Limit()) {
			limitResolution = resolution
		}
	}
	pathFormatter, err := pathing.NewEventStoragePathFormatter(applicationName, clusterID, CollectorEventName)
	if err != nil {
		return nil, fmt.Errorf("failed to create path formatter for scrape controller: %s", err.Error())
	}

	encoder := exporter.NewBingenFileEncoder[UpdateSet]()
	exp := exporter.NewEventStorageExporter(
		pathFormatter,
		encoder,
		store,
	)

	return &Walinator{
		storage:         store,
		paths:           pathFormatter,
		exporter:        exp,
		limitResolution: limitResolution,
		updater:         updater,
		restoreWorkers:  restoreWorkers,
	}, nil
}

func (w *Walinator) Start() {
	w.clean()
	w.restore()

	// Start cleaning function
	go func() {
		for {
			time.Sleep(w.limitResolution.Next().Sub(time.Now().UTC()))
			w.clean()
		}
	}()
}

// restore applies updates from wal files to restore the state of the previous updater(repo).
// Updates are applied in file order on one goroutine, and each worker can hold one decoded
// file while it waits, so the restore keeps up to restoreWorkers+1 decoded files in memory.
func (w *Walinator) restore() {
	fileInfos, err := w.getFileInfos()
	if err != nil {
		log.Errorf("failed to retrieve updates files: %s", err.Error())
	}
	limit := w.limitResolution.Limit()
	log.Infof("restoring %d wal files with %d workers", len(fileInfos), w.restoreWorkers)

	workerFn := func(fi fileInfo) *UpdateSet {
		if fi.timestamp.Before(limit) {
			return nil
		}

		b, err := w.storage.Read(fi.name)
		if err != nil {
			log.Errorf("failed to load file contents for '%s': %s", fi.name, err.Error())
			return nil
		}

		updateSet, err := deserializeUpdateSet(fi.ext, b)
		if err != nil {
			log.Errorf("failed to deserialize file contents for '%s': %s", fi.name, err.Error())
			return nil
		}

		if updateSet.Timestamp.IsZero() {
			updateSet.Timestamp = fi.timestamp
		}
		addMissingPodResourcesReserved(updateSet)

		return updateSet
	}

	processFn := func(updateSet *UpdateSet) {
		w.updater.Update(updateSet)
	}
	worker.ConcurrentOrderedProcessWith(w.restoreWorkers, workerFn, fileInfos, processFn)
}

// addMissingPodResourcesReserved adds PodResourcesReserved to update sets saved by versions that did
// not have it, which measured the active time of a pod from its running containers. Without it, pods
// would have no active time, and so no allocation, for the time before the upgrade.
func addMissingPodResourcesReserved(updateSet *UpdateSet) {
	var reserved []Update
	for _, update := range updateSet.Updates {
		switch update.Name {
		case walVersionMetric:
			return
		case KubePodContainerStatusRunning:
			reserved = append(reserved, Update{
				Name:   PodResourcesReserved,
				Labels: update.Labels,
			})
		}
	}
	updateSet.Updates = append(updateSet.Updates, reserved...)
}

func deserializeUpdateSet(ext string, b []byte) (*UpdateSet, error) {
	extSplit := strings.Split(ext, ".")
	lastElem := extSplit[len(extSplit)-1]
	switch lastElem {
	case "json":
		updateSet := &UpdateSet{}
		err := json.Unmarshal(b, updateSet)
		if err != nil {
			return nil, fmt.Errorf("failed to unmarshal json: %w", err)
		}
		return updateSet, nil
	case "gz":
		buf := bytes.NewBuffer(b)
		reader, err := gzip.NewReader(buf)
		if err != nil {
			return nil, fmt.Errorf("failed to decompress gzip: %w", err)

		}
		defer reader.Close()
		decompressed, err := io.ReadAll(reader)
		if err != nil {
			return nil, fmt.Errorf("failed to read decompressed gzip: %w", err)
		}

		return deserializeUpdateSet(strings.TrimSuffix(ext, ".gz"), decompressed)
	case "bingen":
		updateSet := new(UpdateSet)
		err := updateSet.UnmarshalBinary(b)
		if err != nil {
			return nil, fmt.Errorf("failed to unmarshal bingen: %w", err)
		}
		return updateSet, nil
	}

	return nil, fmt.Errorf("unrecognized extension: '%s'", ext)
}

// Update calls update on the previous updater(repo) and then exports the update to storage
func (w *Walinator) Update(
	updateSet *UpdateSet,
) {
	if updateSet == nil {
		return
	}

	// run update
	w.updater.Update(updateSet)

	saved := &UpdateSet{
		Timestamp: updateSet.Timestamp,
		Updates:   append(slices.Clip(updateSet.Updates), Update{Name: walVersionMetric, Value: walVersion}),
	}
	err := w.exporter.Export(saved.Timestamp, saved)
	if err != nil {
		log.Errorf("failed to export update results: %s", err.Error())
	}
}

// getFileInfos returns a sorted slice of fileInfo
func (w *Walinator) getFileInfos() ([]fileInfo, error) {
	dirPath := w.paths.Dir()
	files, err := w.storage.List(dirPath)
	if err != nil {
		return nil, fmt.Errorf("failed to list files in scrape controller: %w", err)
	}
	var fileInfos []fileInfo
	for _, file := range files {
		fileName := path.Base(file.Name)
		fileNameComponents := strings.SplitN(fileName, ".", 2)
		if len(fileNameComponents) != 2 {
			log.Errorf("file has invalid name: %s", fileName)
			continue
		}
		timeString := fileNameComponents[0]
		timestamp, err := time.Parse(pathing.EventStorageTimeFormat, timeString)
		if err != nil {
			log.Errorf("failed to parse fileName %s: %s", fileName, err.Error())
			continue
		}
		ext := fileNameComponents[1]
		fileInfos = append(fileInfos, fileInfo{
			name:      w.paths.ToFullPath("", timestamp, ext),
			timestamp: timestamp,
			ext:       ext,
		})
	}
	sort.Slice(fileInfos, func(i, j int) bool {
		return fileInfos[i].timestamp.Before(fileInfos[j].timestamp)
	})
	return fileInfos, nil
}

// clean removes files that are older than the limit resolution from the storage
func (w *Walinator) clean() {
	fileInfos, err := w.getFileInfos()
	if err != nil {
		log.Errorf("failed to retrieve file info for cleaning: %s", err.Error())
	}
	limit := w.limitResolution.Limit()
	for _, fi := range fileInfos {
		if !limit.After(fi.timestamp) {
			continue
		}
		err = w.storage.Remove(fi.name)
		if err != nil {
			log.Errorf("failed to remove file '%s': %s", fi.name, err.Error())
		}
	}
}
