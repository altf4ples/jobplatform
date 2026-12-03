package observability

import (
	"net/http/httptest"
	"strings"
	"testing"
)

func TestMetricsHandlerExportsCounters(t *testing.T) {
	m := &Metrics{}
	m.HTTPRequests.Add(4)
	m.JobsCreated.Add(2)
	m.JobsSucceeded.Add(1)
	m.JobsRetried.Add(3)
	m.JobsDead.Add(1)
	rr := httptest.NewRecorder()
	m.Handler().ServeHTTP(rr, httptest.NewRequest("GET", "/metrics", nil))
	body := rr.Body.String()
	for _, want := range []string{"jobplatform_http_requests_total 4", "jobplatform_jobs_created_total 2", `result="success"} 1`, `result="retry"} 3`, `result="dead"} 1`} {
		if !strings.Contains(body, want) {
			t.Errorf("metrics output missing %q", want)
		}
	}
}
