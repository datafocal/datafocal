package seedcorpus

import (
	"fmt"
	"strconv"
	"time"

	"github.com/datafocal/datafocal/internal/pattern"
)

const (
	// ScenarioWideValues overflows DefaultMaxValueSeries across services in one hour.
	ScenarioWideValues Scenario = "wide-values"
	// ScenarioWideEnums has ~100 enum columns over 30 minutes with a real pattern to focus on.
	ScenarioWideEnums Scenario = "wide-enums"
	// ScenarioAgentHost pairs agent session transcripts with host journal and resource logs over 6 hours.
	ScenarioAgentHost Scenario = "agent-host"
	// ScenarioManyServices builds a 150-service topology over one hour for cold service_graph settles.
	ScenarioManyServices Scenario = "many-services"
	// ScenarioMultiDay spans 30 days of hourly segments across 6 services to exercise the >24h cliff.
	ScenarioMultiDay Scenario = "multi-day"
)

// PerfStart is the fixed anchor time for the reproducible performance benchmark shapes.
func PerfStart() time.Time { return time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC) }

// WideEnumsPattern is the real pattern_id present in ScenarioWideEnums for focus/explain_spike.
func WideEnumsPattern() string {
	return pattern.ID(pattern.Mask("request failed on shard 1"))
}

// MultiDaySpan is the duration covered by ScenarioMultiDay.
const MultiDaySpan = 30 * 24 * time.Hour

// --- wide-values ---

func wideValuesStreams() []func() stream {
	const services = 10
	gens := make([]func() stream, services)
	for i := range services {
		svc := fmt.Sprintf("svc-%02d", i)
		gens[i] = func() stream { return genWideValuesService(svc, i) }
	}
	return gens
}

func genWideValuesService(service string, svcIdx int) stream {
	const (
		rowsPerService = 1200
		attrCols       = 6
		valsPerCol     = 200
		codeVals       = 400
	)
	s := stream{service: service, segmentWidth: 5 * time.Minute}
	r := rngFor(service, nil)
	start := PerfStart()
	statuses := []string{"200", "200", "200", "400", "500", "503"}
	for i := range rowsPerService {
		ts := start.Add(time.Duration(i) * 3 * time.Second)
		status := statuses[r.Intn(len(statuses))]
		if svcIdx == 0 && i >= rowsPerService*5/6 {
			status = "503"
		}
		attrs := map[string]string{
			"status":   status,
			"err_code": strconv.Itoa(1000 + (i+svcIdx*37)%codeVals),
		}
		for c := range attrCols {
			attrs[fmt.Sprintf("s%02d_attr_%02d", svcIdx, c)] = fmt.Sprintf("v%03d", (i+c*31)%valsPerCol)
		}
		s.emit(ts, "info", fmt.Sprintf("handled request %d status %s", i, status), attrs)
	}
	return s
}

// --- wide-enums ---

func wideEnumsStreams() []func() stream {
	const services = 4
	gens := make([]func() stream, services)
	for i := range services {
		svc := fmt.Sprintf("api-%d", i)
		gens[i] = func() stream { return genWideEnumsService(svc) }
	}
	return gens
}

func genWideEnumsService(service string) stream {
	const (
		rowsPerService = 15000
		enumCols       = 100
		enumCard       = 8
	)
	s := stream{service: service, segmentWidth: 5 * time.Minute}
	r := rngFor(service, nil)
	start := PerfStart()
	colNames := make([]string, enumCols)
	for c := range enumCols {
		colNames[c] = fmt.Sprintf("enum_%02d", c)
	}
	for i := range rowsPerService {
		ts := start.Add(time.Duration(i) * (30 * time.Minute) / rowsPerService)
		isFault := i%10 == 0
		attrs := make(map[string]string, enumCols)
		for c, name := range colNames {
			v := r.Intn(enumCard)
			if isFault && c < 2 {
				v = enumCard - 1
			}
			attrs[name] = "v" + strconv.Itoa(v)
		}
		if isFault {
			s.emit(ts, "error", fmt.Sprintf("request failed on shard %d", i%16), attrs)
		} else {
			s.emit(ts, "info", fmt.Sprintf("request ok on shard %d", i%16), attrs)
		}
	}
	return s
}

// --- agent-host ---

func agentHostStreams() []func() stream {
	units := []string{
		"systemd-journald", "sshd", "dockerd", "kubelet", "containerd",
		"cron", "NetworkManager", "avahi-daemon", "dbus", "polkit",
		"rsyslog", "chronyd", "udev", "auditd", "kernel",
	}
	gens := make([]func() stream, 0, len(units)+2)
	gens = append(gens, genAgentTranscripts, genAgentHostResources)
	for _, u := range units {
		unit := u
		gens = append(gens, func() stream { return genJournalUnit(unit) })
	}
	return gens
}

func genAgentTranscripts() stream {
	const (
		hours     = 6
		rowsPerHr = 600
		sessions  = 12
	)
	s := stream{service: "claude", segmentWidth: time.Hour}
	r := rngFor(s.service, nil)
	start := PerfStart()
	models := []string{"claude-sonnet-4-6", "claude-opus-4-6", "claude-haiku-4-5"}
	tools := []string{"read_file", "edit_file", "run_command", "grep_search"}
	for h := range hours {
		for i := range rowsPerHr {
			ts := start.Add(time.Duration(h)*time.Hour + time.Duration(i)*6*time.Second)
			sess := fmt.Sprintf("00000000-0000-4000-8000-%012d", (h*rowsPerHr+i)%sessions)
			model := models[(h+i)%len(models)]
			inTok := 500 + r.Intn(4000)
			outTok := 100 + r.Intn(1200)
			cacheRead := r.Intn(20000)
			s.emit(ts, "info", fmt.Sprintf("assistant turn %d completed in %d ms", i, 200+r.Intn(1800)), map[string]string{
				transcriptKeys.Session: sess,
				transcriptKeys.Request: fmt.Sprintf("req-%02d-%04d", h, i),
				"model":                model,
				"tool_name":            tools[i%len(tools)],
				"input_tokens":         strconv.Itoa(inTok),
				"output_tokens":        strconv.Itoa(outTok),
				"cache_read_tokens":    strconv.Itoa(cacheRead),
				"host":                 "workstation-1",
			})
		}
	}
	return s
}

func genAgentHostResources() stream {
	const hours = 6
	s := stream{service: "cadvisor", segmentWidth: time.Hour}
	r := rngFor(s.service, nil)
	start := PerfStart()
	containers := []string{"minio", "querier", "compactor", "collector"}
	cpu := make([]float64, len(containers))
	for m := range hours * 60 {
		ts := start.Add(time.Duration(m) * time.Minute)
		for ci, name := range containers {
			cpu[ci] += 0.5 + r.Float64()*2.0
			mem := 128<<20 + r.Intn(256<<20)
			s.emit(ts, "info", fmt.Sprintf("container %s sample %d", name, m), map[string]string{
				"container":    name,
				"host":         "workstation-1",
				"cpu_seconds":  strconv.FormatFloat(cpu[ci], 'f', 2, 64),
				"memory_bytes": strconv.Itoa(mem),
			})
		}
	}
	return s
}

func genJournalUnit(unit string) stream {
	const (
		hours     = 6
		rowsPerHr = 40
	)
	s := stream{service: unit, segmentWidth: time.Hour}
	r := rngFor(unit, nil)
	start := PerfStart()
	for h := range hours {
		for i := range rowsPerHr {
			ts := start.Add(time.Duration(h)*time.Hour + time.Duration(i)*90*time.Second)
			s.emit(ts, "info", fmt.Sprintf("unit %s heartbeat %d latency %d ms", unit, i, 1+r.Intn(50)), map[string]string{
				"host":         "workstation-1",
				"systemd_unit": unit + ".service",
			})
		}
	}
	return s
}

// --- many-services ---

func manyServicesStreams() []func() stream {
	const services = 150
	gens := make([]func() stream, services)
	for i := range services {
		idx := i
		gens[i] = func() stream { return genManyService(idx, services) }
	}
	return gens
}

func genManyService(idx, total int) stream {
	const rows = 40
	svc := fmt.Sprintf("svc-%03d", idx)
	peer := fmt.Sprintf("svc-%03d", (idx+1)%total)
	host := fmt.Sprintf("host-%02d", idx%15)
	s := stream{service: svc, segmentWidth: 15 * time.Minute}
	r := rngFor(svc, nil)
	start := PerfStart()
	for i := range rows {
		ts := start.Add(time.Duration(i) * 90 * time.Second)
		s.emit(ts, "info", fmt.Sprintf("rpc to %s ok %d ms", peer, 5+r.Intn(80)), map[string]string{
			"host":         host,
			"peer":         peer,
			"trace_id":     fmt.Sprintf("tr-%03d-%02d", (idx+i)%total, i%10),
			"region":       fmt.Sprintf("az-%d", idx%3),
			"http_method":  []string{"GET", "POST"}[i%2],
			"status_class": "2xx",
		})
	}
	return s
}

// --- multi-day (30 days) ---

func multiDayStreams() []func() stream {
	services := []string{"api", "auth", "billing", "db", "worker", "agent"}
	gens := make([]func() stream, len(services))
	for i, name := range services {
		svc := name
		idx := i
		gens[i] = func() stream { return genMultiDayService(svc, idx) }
	}
	return gens
}

func genMultiDayService(service string, idx int) stream {
	const (
		totalHours = 30 * 24
		rowsPerHr  = 4
	)
	s := stream{service: service, segmentWidth: time.Hour}
	r := rngFor(service, nil)
	start := PerfStart()
	models := []string{"claude-sonnet-4-6", "claude-haiku-4-5"}
	for h := range totalHours {
		hourStart := start.Add(time.Duration(h) * time.Hour)
		for i := range rowsPerHr {
			ts := hourStart.Add(time.Duration(i) * 15 * time.Minute)
			level := "info"
			status := "200"
			if h%24 == 14 && i == 0 && idx == 0 {
				level = "error"
				status = "500"
			}
			attrs := map[string]string{
				"host":   fmt.Sprintf("node-%d", idx%3),
				"status": status,
				"region": []string{"us-east", "eu-west"}[(h+i)%2],
			}
			if service == "agent" {
				attrs["model"] = models[i%len(models)]
				attrs["input_tokens"] = strconv.Itoa(1000 + r.Intn(2000))
				attrs["output_tokens"] = strconv.Itoa(200 + r.Intn(800))
			}
			s.emit(ts, level, fmt.Sprintf("processed op %d in %d ms", h*rowsPerHr+i, 10+r.Intn(120)), attrs)
		}
	}
	return s
}
