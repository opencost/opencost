package matrix

import (
	"encoding/xml"
	"fmt"
	"io"
	"strconv"
)

type junitSuite struct {
	XMLName  xml.Name    `xml:"testsuite"`
	Name     string      `xml:"name,attr"`
	Tests    int         `xml:"tests,attr"`
	Failures int         `xml:"failures,attr"`
	Skipped  int         `xml:"skipped,attr"`
	Cases    []junitCase `xml:"testcase"`
}

type junitCase struct {
	Name    string        `xml:"name,attr"`
	Time    string        `xml:"time,attr,omitempty"`
	Failure *junitMessage `xml:"failure"`
	Skipped *junitMessage `xml:"skipped"`
}

type junitMessage struct {
	Message string `xml:"message,attr"`
}

// WriteJUnit writes a JUnit report of the run. Uncovered cases are skipped, mandatory
// uncovered cases and Bingen failures are failures, and expected failures are skipped.
func WriteJUnit(w io.Writer, checks []Check, uncovered, mandatoryUncovered, unsupported []string) error {
	suite := junitSuite{Name: "opencost-regression-incomplete"}
	expectedFailures, bingenCount := 0, 0
	for _, c := range checks {
		expectedFailures += len(c.ExpectedFailures)
		bingenCount += len(c.BingenResults)
		if c.ExitCode != 0 {
			suite.Failures++
		}
		tc := junitCase{Name: c.Name, Time: strconv.FormatFloat(c.ElapsedSeconds, 'f', -1, 64)}
		if c.ExitCode != 0 {
			tc.Failure = &junitMessage{fmt.Sprintf("exit %d; see %s", c.ExitCode, c.Log)}
		}
		suite.Cases = append(suite.Cases, tc)
		for _, f := range c.ExpectedFailures {
			suite.Cases = append(suite.Cases, junitCase{Name: c.Name + ": " + f.Issue, Skipped: &junitMessage{f.Assertion}})
		}
		for _, r := range c.BingenResults {
			tc := junitCase{Name: fmt.Sprintf("%s: bingen-%s/%s", c.Name, r.Output, r.Source)}
			switch r.Status {
			case StatusExpectedFailure:
				tc.Skipped = &junitMessage{r.Detail}
				suite.Skipped++
			case StatusFailed:
				tc.Failure = &junitMessage{r.Detail}
				suite.Failures++
			}
			suite.Cases = append(suite.Cases, tc)
		}
	}
	for _, name := range mandatoryUncovered {
		suite.Cases = append(suite.Cases, junitCase{Name: "required: " + name, Failure: &junitMessage{"Required output is not implemented"}})
		suite.Failures++
	}
	for _, name := range uncovered {
		suite.Cases = append(suite.Cases, junitCase{Name: "uncovered: " + name, Skipped: &junitMessage{"Not implemented"}})
	}
	for _, name := range unsupported {
		suite.Cases = append(suite.Cases, junitCase{Name: "unsupported: " + name, Skipped: &junitMessage{"Unsupported source and output combination"}})
	}
	suite.Tests = len(checks) + expectedFailures + bingenCount + len(uncovered) + len(mandatoryUncovered) + len(unsupported)
	suite.Skipped += expectedFailures + len(uncovered) + len(unsupported)
	out, err := xml.MarshalIndent(suite, "", "  ")
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(w, "%s%s\n", xml.Header, out)
	return err
}
