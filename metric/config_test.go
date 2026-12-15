package metric_test

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	metricv1 "github.com/OpenPhase-Labs-Org/tsigma-contract/gen/go/tsigma/metric/v1"
	"github.com/OpenPhase-Labs-Org/tsigma-sdk/metric"
	"github.com/OpenPhase-Labs-Org/tsigma-sdk/metric/metrictest"
)

func version(id string, from time.Time, name string) *metricv1.SignalVersion {
	return &metricv1.SignalVersion{Id: id, EffectiveFrom: timestamppb.New(from), PrimaryName: name}
}

func signalConfig(id, rev string, vs ...*metricv1.SignalVersion) *metricv1.SignalConfig {
	return &metricv1.SignalConfig{SignalId: id, Revision: rev, Versions: vs}
}

var (
	jan = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	jun = time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
)

func TestAtPicksTheVersionInForce(t *testing.T) {
	c := &metric.SignalConfig{Versions: []*metric.SignalVersion{version("a", jan, "A"), version("b", jun, "B")}}
	for _, tc := range []struct {
		at   time.Time
		want string
	}{
		{jan.Add(-time.Second), ""},
		{jan, "a"},
		{jun.Add(-time.Nanosecond), "a"},
		{jun, "b"},
		{jun.AddDate(5, 0, 0), "b"},
	} {
		got := ""
		if v := c.At(tc.at); v != nil {
			got = v.GetId()
		}
		if got != tc.want {
			t.Errorf("At(%v) = %q, want %q", tc.at, got, tc.want)
		}
	}
	if (&metric.SignalConfig{}).At(jan) != nil {
		t.Error("At on no versions is not nil")
	}
}

func TestGetBeforeTheClientDialedFails(t *testing.T) {
	_, err := metric.NewConfigs().Get(context.Background(), map[string]string{"0042": "r1"})
	if !errors.Is(err, metric.ErrNotConnected) {
		t.Fatalf("Get err = %v, want ErrNotConnected", err)
	}
}

func TestGetWithNothingToAskNeedsNoConnection(t *testing.T) {
	got, err := metric.NewConfigs().Get(context.Background(), nil)
	if err != nil || len(got) != 0 {
		t.Fatalf("Get = %v, %v; want empty, nil", got, err)
	}
}

func TestGetFetchesOnceAndAgainOnlyWhenTheRevisionChanges(t *testing.T) {
	cfgs := metric.NewConfigs()
	s := start(t, metric.Plugin{ID: "demo", Configs: cfgs})
	s.host.SetConfigs(signalConfig("0042", "r1", version("a", jan, "Main & First")))
	ctx := context.Background()

	got, err := cfgs.Get(ctx, map[string]string{"0042": "r1"})
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if c := got["0042"]; c == nil || c.Revision != "r1" || c.At(jun).GetPrimaryName() != "Main & First" {
		t.Fatalf("Get = %+v", got)
	}
	if _, err := cfgs.Get(ctx, map[string]string{"0042": "r1"}); err != nil {
		t.Fatalf("Get again: %v", err)
	}
	if n := len(s.host.ConfigCalls()); n != 1 {
		t.Fatalf("%d host calls after a repeated revision, want 1", n)
	}

	s.host.SetConfigs(signalConfig("0042", "r2", version("a", jan, "Main & First"), version("b", jun, "Main & Second")))
	got, err = cfgs.Get(ctx, map[string]string{"0042": "r2"})
	if err != nil {
		t.Fatalf("Get new revision: %v", err)
	}
	if c := got["0042"]; c.Revision != "r2" || c.At(jun).GetPrimaryName() != "Main & Second" {
		t.Fatalf("Get after a new revision = %+v", c)
	}
	if n := len(s.host.ConfigCalls()); n != 2 {
		t.Fatalf("%d host calls, want 2", n)
	}
}

func TestGetFetchesOnlyTheStaleSignalsAndSkipsUnknownOnes(t *testing.T) {
	cfgs := metric.NewConfigs()
	s := start(t, metric.Plugin{ID: "demo", Configs: cfgs})
	s.host.SetConfigs(signalConfig("0001", "a", version("v", jan, "One")), signalConfig("0002", "b", version("v", jan, "Two")))
	ctx := context.Background()
	if _, err := cfgs.Get(ctx, map[string]string{"0001": "a"}); err != nil {
		t.Fatalf("Get: %v", err)
	}
	got, err := cfgs.Get(ctx, map[string]string{"0001": "a", "0002": "b", "0003": "c"})
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if len(got) != 2 || got["0001"] == nil || got["0002"] == nil || got["0003"] != nil {
		t.Fatalf("Get = %v, want 0001 and 0002 only", got)
	}
	calls := s.host.ConfigCalls()
	if len(calls) != 2 || fmt.Sprint(calls[1]) != "[0002 0003]" {
		t.Fatalf("host calls = %v, want the second to ask for 0002 and 0003", calls)
	}
}

func TestGetForgetsASignalTheHostNoLongerKnows(t *testing.T) {
	cfgs := metric.NewConfigs()
	s := start(t, metric.Plugin{ID: "demo", Configs: cfgs})
	s.host.SetConfigs(signalConfig("0042", "r1", version("a", jan, "A")))
	ctx := context.Background()
	if _, err := cfgs.Get(ctx, map[string]string{"0042": "r1"}); err != nil {
		t.Fatalf("Get: %v", err)
	}
	s.host.SetConfigs()
	got, err := cfgs.Get(ctx, map[string]string{"0042": "r2"})
	if err != nil || len(got) != 0 {
		t.Fatalf("Get = %v, %v; want nothing for a signal the host dropped", got, err)
	}
}

func TestGetAsksInChunksOfAtMostFiveHundred(t *testing.T) {
	cfgs := metric.NewConfigs()
	s := start(t, metric.Plugin{ID: "demo", Configs: cfgs})
	revs := map[string]string{}
	var all []*metricv1.SignalConfig
	for i := 0; i < 1203; i++ {
		id := fmt.Sprintf("%05d", i)
		revs[id] = "r"
		all = append(all, signalConfig(id, "r", version("v", jan, "S"+strconv.Itoa(i))))
	}
	s.host.SetConfigs(all...)
	got, err := cfgs.Get(context.Background(), revs)
	if err != nil || len(got) != 1203 {
		t.Fatalf("Get = %d signals, err %v; want 1203", len(got), err)
	}
	calls := s.host.ConfigCalls()
	if len(calls) == 3 && (calls[0][0] != "00000" || calls[0][499] != "00499" || calls[2][202] != "01202") {
		t.Fatalf("calls are not in id order: %q %q %q", calls[0][0], calls[0][499], calls[2][202])
	}
	if len(calls) != 3 || len(calls[0]) != 500 || len(calls[1]) != 500 || len(calls[2]) != 203 {
		sizes := []int{}
		for _, c := range calls {
			sizes = append(sizes, len(c))
		}
		t.Fatalf("call sizes = %v, want [500 500 203]", sizes)
	}
}

func TestGetReportsAHostFailure(t *testing.T) {
	cfgs := metric.NewConfigs()
	s := start(t, metric.Plugin{ID: "demo", Configs: cfgs})
	s.host.FailConfigs(status.Error(codes.Unavailable, "database down"))
	_, err := cfgs.Get(context.Background(), map[string]string{"0042": "r1"})
	if status.Code(errors.Unwrap(err)) != codes.Unavailable && status.Code(err) != codes.Unavailable {
		t.Fatalf("Get err = %v, want the host's Unavailable", err)
	}
	s.host.FailConfigs(nil)
	s.host.SetConfigs(signalConfig("0042", "r1", version("a", jan, "A")))
	if got, err := cfgs.Get(context.Background(), map[string]string{"0042": "r1"}); err != nil || len(got) != 1 {
		t.Fatalf("Get after the host recovered = %v, %v", got, err)
	}
}

func TestABatchCarriesItsConfigRevisions(t *testing.T) {
	rec := &recorder{}
	s := start(t, metric.Plugin{ID: "demo", Feed: rec})
	data, err := metric.EncodeEvents([]metric.Event{ev("0042", 1, 2, 1, t0)})
	if err != nil {
		t.Fatalf("EncodeEvents: %v", err)
	}
	s.host.SendRawBatch(t, &metricv1.CommittedBatch{Position: "1", Final: true, EventsArrowIpc: data, SignalConfigRevisions: map[string]string{"0042": "r9"}})
	waitFor(t, "the batch", func() bool { return len(rec.all()) == 1 })
	if got := rec.all()[0].ConfigRevisions["0042"]; got != "r9" {
		t.Fatalf("ConfigRevisions = %v, want 0042 r9", rec.all()[0].ConfigRevisions)
	}
}

func TestAReportCallCarriesItsConfigRevisionsAndCanFetchTheConfig(t *testing.T) {
	cfgs := metric.NewConfigs()
	p := metric.Plugin{ID: "demo", Configs: cfgs, Reports: []metric.Report{{
		Name: "names",
		Run: func(ctx context.Context, req metric.Request) (*metric.Table, error) {
			got, err := cfgs.Get(ctx, req.ConfigRevisions)
			if err != nil {
				return nil, err
			}
			tab := metric.NewTable(metric.Column{Name: "name", Type: metric.String})
			for _, c := range got {
				if err := tab.Append(c.At(jun).GetPrimaryName()); err != nil {
					return nil, err
				}
			}
			return tab, nil
		},
	}}}
	s := start(t, p)
	s.host.SetConfigs(signalConfig("0042", "r1", version("a", jan, "Main & First")))
	id := s.host.StartCallRevisions(t, "names", map[string]any{}, nil, map[string]string{"0042": "r1"})
	res := s.host.WaitCall(t, id)
	if res.End.GetCode() != 0 || len(res.Rows) != 1 || res.Rows[0][0] != "Main & First" {
		t.Fatalf("call = end %v rows %v", res.End, res.Rows)
	}
}

func TestTheFakeHostRefusesABadTokenAndTooManyIds(t *testing.T) {
	h := metrictest.New(t)
	conn, err := h.Dial(context.Background())
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	cl := metricv1.NewMetricHostServiceClient(conn)
	_, err = cl.GetSignalConfig(context.Background(), &metricv1.GetSignalConfigRequest{})
	if status.Code(err) != codes.Unauthenticated {
		t.Fatalf("no token: code %v, want Unauthenticated", status.Code(err))
	}
	ctx := metadata.AppendToOutgoingContext(context.Background(), "authorization", "Bearer "+metrictest.Token)
	_, err = cl.GetSignalConfig(ctx, &metricv1.GetSignalConfigRequest{SignalIds: make([]string, 501)})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("501 ids: code %v, want InvalidArgument", status.Code(err))
	}
}
