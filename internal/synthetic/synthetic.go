// Package synthetic implements a deterministic deploy-guard-driver.v1 test driver.
package synthetic

import (
	"context"
	jsonv2 "encoding/json/v2"
	"fmt"
	"io"
	"maps"
	"os"
	"strconv"
	"time"

	"github.com/mikomiel/deploy-guard/internal/contract"
	"github.com/mikomiel/deploy-guard/internal/driver"
)

type callLog struct {
	Verb      driver.Verb `json:"verb"`
	RequestID string      `json:"request_id"`
	Target    string      `json:"target,omitzero"`
	Operation string      `json:"operation"`
}

// Run executes one deploy-guard-driver.v1 invocation configured by SYNTH_* env vars.
func Run(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprintln(stderr, "synthetic driver: missing verb")
		return 2
	}
	verb := driver.Verb(args[len(args)-1])
	if !verb.Valid() {
		fmt.Fprintf(stderr, "synthetic driver: invalid verb %q\n", verb)
		return 2
	}
	raw, err := io.ReadAll(io.LimitReader(stdin, driver.MaxMessageBytes+1))
	if err != nil {
		fmt.Fprintf(stderr, "synthetic driver: read stdin: %v\n", err)
		return 2
	}
	req, err := driver.DecodeRequest(raw)
	if err != nil {
		fmt.Fprintf(stderr, "synthetic driver: decode request: %v\n", err)
		return 2
	}
	if req.Verb != verb {
		fmt.Fprintf(stderr, "synthetic driver: arg verb %q != payload verb %q\n", verb, req.Verb)
		return 2
	}
	if logPath := os.Getenv("SYNTH_LOG_FILE"); logPath != "" {
		if err := appendCallLog(logPath, callLog{
			Verb:      req.Verb,
			RequestID: req.RequestID,
			Target:    req.Target,
			Operation: req.Operation,
		}); err != nil {
			fmt.Fprintf(stderr, "synthetic driver: write call log: %v\n", err)
			return 2
		}
	}
	if rawDelay := os.Getenv("SYNTH_DELAY_MS"); rawDelay != "" {
		ms, convErr := strconv.Atoi(rawDelay)
		if convErr != nil || ms < 0 {
			fmt.Fprintf(stderr, "synthetic driver: invalid SYNTH_DELAY_MS %q\n", rawDelay)
			return 2
		}
		if ms > 0 {
			timer := time.NewTimer(time.Duration(ms) * time.Millisecond)
			select {
			case <-timer.C:
			case <-ctx.Done():
				timer.Stop()
				return 1
			}
		}
	}

	mode := os.Getenv("SYNTH_MODE")
	if mode == "hang" {
		<-ctx.Done()
		return 1
	}

	var pins map[string]string
	if rawPins := os.Getenv("SYNTH_PINS_JSON"); rawPins != "" {
		if err := jsonv2.Unmarshal([]byte(rawPins), &pins); err != nil {
			fmt.Fprintf(stderr, "synthetic driver: invalid SYNTH_PINS_JSON: %v\n", err)
			return 2
		}
	} else if len(req.Pins) > 0 {
		pins = maps.Clone(req.Pins)
	}

	summary := "synthetic " + string(verb)
	if echoKey := os.Getenv("SYNTH_ENV_ECHO"); echoKey != "" {
		val, ok := os.LookupEnv(echoKey)
		summary = fmt.Sprintf("%s=%s(set=%t)", echoKey, val, ok)
	}

	resp := driver.Response{
		Protocol:  driver.ProtocolVersion,
		Verb:      verb,
		RequestID: req.RequestID,
		Outcome:   contract.OutcomeOK,
		Summary:   summary,
		Pins:      pins,
	}
	exitCode := 0

	switch mode {
	case "refuse_busy":
		resp.Outcome = contract.OutcomeRefused
		resp.State = contract.StateRefused
		resp.Contention = contract.ContentionBusyRetryable
		resp.Summary = "synthetic busy"
		exitCode = 1
	case "refuse_foreign":
		resp.Outcome = contract.OutcomeRefused
		resp.State = contract.StateRefused
		resp.Contention = contract.ContentionForeignMarkerHeld
		resp.ContentionOwner = "other-run"
		resp.Summary = "synthetic foreign marker"
		exitCode = 1
	case "invalid_request":
		resp.Outcome = contract.OutcomeInvalidRequest
		resp.State = contract.StateRefused
		resp.Summary = "synthetic invalid request"
		exitCode = 1
	default:
		switch verb {
		case driver.VerbPlan:
			if mode == "empty_plan" {
				resp.Stages = []driver.StageSpec{}
			} else {
				resp.Stages = []driver.StageSpec{{ID: "apply", Name: "apply"}}
			}
		case driver.VerbRun:
			switch mode {
			case "fail":
				resp.State = contract.StateFailed
				resp.Summary = "synthetic failure"
				exitCode = 1
			case "uncertain":
				resp.Outcome = contract.OutcomeUncertain
				resp.State = contract.StateUncertain
				resp.Summary = "synthetic uncertain"
				exitCode = 1
			default:
				resp.State = contract.StateSucceeded
				if rawStages, ok := req.Params["planned_stages"]; ok && len(rawStages) > 0 {
					var stages []driver.StageSpec
					if err := jsonv2.Unmarshal(rawStages, &stages); err != nil {
						fmt.Fprintf(stderr, "synthetic driver: invalid planned_stages: %v\n", err)
						return 2
					}
					steps := make([]driver.StepResult, 0, len(stages))
					for _, st := range stages {
						steps = append(steps, driver.StepResult{StageID: st.ID, Verdict: contract.VerdictPass, Summary: "synthetic ok"})
					}
					resp.Steps = steps
				}
			}
		case driver.VerbObserve:
			switch mode {
			case "observed_running":
				resp.Observed = &driver.ObserveStatus{Alive: true, State: contract.StateRunning, Detail: "still running"}
			case "observed_failed":
				resp.Observed = &driver.ObserveStatus{Alive: false, ChildrenExited: true, State: contract.StateFailed, Detail: "failed"}
			case "observed_unknown", "uncertain":
				resp.Observed = &driver.ObserveStatus{Alive: false, ChildrenExited: false, State: contract.StateUncertain, Detail: "unknown"}
			default:
				resp.Observed = &driver.ObserveStatus{Alive: false, ChildrenExited: true, State: contract.StateSucceeded, Detail: "done"}
				if rawStages, ok := req.Params["planned_stages"]; ok && len(rawStages) > 0 {
					var stages []driver.StageSpec
					if err := jsonv2.Unmarshal(rawStages, &stages); err != nil {
						fmt.Fprintf(stderr, "synthetic driver: invalid planned_stages: %v\n", err)
						return 2
					}
					steps := make([]driver.StepResult, 0, len(stages))
					for _, st := range stages {
						steps = append(steps, driver.StepResult{StageID: st.ID, Verdict: contract.VerdictPass, Summary: "synthetic ok"})
					}
					resp.Steps = steps
				}
			}
		case driver.VerbStop:
			resp.State = contract.StateCanceled
		}
	}

	out, err := driver.MarshalResponse(resp)
	if err != nil {
		fmt.Fprintf(stderr, "synthetic driver: marshal response: %v\n", err)
		return 2
	}
	if _, err := stdout.Write(append(out, '\n')); err != nil {
		fmt.Fprintf(stderr, "synthetic driver: write stdout: %v\n", err)
		return 2
	}
	return exitCode
}

func appendCallLog(path string, entry callLog) error {
	data, err := jsonv2.Marshal(entry, jsonv2.Deterministic(true))
	if err != nil {
		return err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	_, werr := f.Write(append(data, '\n'))
	cerr := f.Close()
	if werr != nil {
		return werr
	}
	return cerr
}
