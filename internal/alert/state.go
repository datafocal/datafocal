package alert

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/datafocal/datafocal/internal/storage"
)

// stateStore coordinates multi-replica evaluation leases, delivery claims, and shared
// alert/target status over storage.Store without deleting objects.
type stateStore struct {
	store  storage.Store
	prefix string
}

func newStateStore(store storage.Store, tenant string) stateStore {
	prefix := ""
	if store != nil && tenant != "" {
		prefix = tenant + "/alerts/"
	}
	return stateStore{store: store, prefix: prefix}
}

func (s stateStore) enabled() bool { return s.store != nil && s.prefix != "" }

// claimSlot wins the evaluation slot for slotUnix via PutIfAbsent; returns false if another
// querier replica already owns it.
func (s stateStore) claimSlot(ctx context.Context, slotUnix int64, at time.Time) (bool, error) {
	if !s.enabled() {
		return true, nil
	}
	key := fmt.Sprintf("%sleases/%020d.json", s.prefix, slotUnix)
	body, _ := json.Marshal(map[string]any{"slot": slotUnix, "claimed_at": at.UTC()})
	err := s.store.PutIfAbsent(ctx, key, body)
	if errors.Is(err, storage.ErrExists) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("alert: claim slot %d: %w", slotUnix, err)
	}
	return true, nil
}

type deliveryClaim struct {
	fp, target, kind string
	sinceMs, seq     int64
}

// claimDelivery atomically claims one (fingerprint, target, kind, sinceMs, seq) delivery so
// concurrent replicas cannot send duplicate notifications on the same transition.
func (s stateStore) claimDelivery(ctx context.Context, c deliveryClaim, at time.Time) (bool, error) {
	if !s.enabled() {
		return true, nil
	}
	key := fmt.Sprintf("%sclaims/%s/%s/%s-%d-%d.json", s.prefix, c.fp, c.target, c.kind, c.sinceMs, c.seq)
	body, _ := json.Marshal(map[string]any{"claimed_at": at.UTC()})
	err := s.store.PutIfAbsent(ctx, key, body)
	if errors.Is(err, storage.ErrExists) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("alert: claim delivery %s: %w", key, err)
	}
	return true, nil
}

func (s stateStore) statusKey() string { return s.prefix + "status.json" }

// loadStatus reads the shared status snapshot, returning an empty Snapshot when none exists yet.
func (s stateStore) loadStatus(ctx context.Context) (Snapshot, bool, error) {
	if !s.enabled() {
		return Snapshot{}, false, nil
	}
	key := s.statusKey()
	keys, err := s.store.List(ctx, key, "")
	if err != nil {
		return Snapshot{}, false, fmt.Errorf("alert: list status: %w", err)
	}
	if !slices.Contains(keys, key) {
		return Snapshot{}, false, nil
	}
	body, err := s.store.GetSuffix(ctx, key, math.MaxInt64)
	if err != nil {
		return Snapshot{}, false, fmt.Errorf("alert: read status: %w", err)
	}
	var snap Snapshot
	if err := json.Unmarshal(body, &snap); err != nil {
		return Snapshot{}, false, fmt.Errorf("alert: decode status: %w", err)
	}
	return snap, true, nil
}

// saveStatus writes the shared status snapshot for all querier replicas to read.
func (s stateStore) saveStatus(ctx context.Context, snap Snapshot) error {
	if !s.enabled() {
		return nil
	}
	body, err := json.Marshal(snap)
	if err != nil {
		return fmt.Errorf("alert: encode status: %w", err)
	}
	if err := s.store.Put(ctx, s.statusKey(), body); err != nil {
		return fmt.Errorf("alert: save status: %w", err)
	}
	return nil
}

// fingerprint hashes an alert's stable identity fields into a short hex ID.
func fingerprint(parts ...string) string {
	h := sha256.New()
	for _, p := range parts {
		_, _ = fmt.Fprintf(h, "%s\x00", p)
	}
	return hex.EncodeToString(h.Sum(nil)[:8])
}

// sortSnapshot orders alerts (firing, pending, no_data, ok; then name/condition/group) and
// targets by name so output is deterministic across calls and replicas.
func sortSnapshot(snap *Snapshot) {
	rank := func(state string) int {
		switch state {
		case StateFiring:
			return 0
		case StatePending:
			return 1
		case StateNoData:
			return 2
		default:
			return 3
		}
	}
	slices.SortFunc(snap.Alerts, func(a, b AlertStatus) int {
		return cmp.Or(
			cmp.Compare(rank(a.State), rank(b.State)),
			strings.Compare(a.Source, b.Source),
			strings.Compare(a.Name, b.Name),
			strings.Compare(a.Policy, b.Policy),
			strings.Compare(a.Condition, b.Condition),
			strings.Compare(a.Group, b.Group),
		)
	})
	for i := range snap.Alerts {
		slices.SortFunc(snap.Alerts[i].Deliveries, func(a, b TargetDelivery) int {
			return strings.Compare(a.Target, b.Target)
		})
	}
	slices.SortFunc(snap.Targets, func(a, b TargetStatus) int {
		return strings.Compare(a.Name, b.Name)
	})
	snap.DeliveryErrors = countDeliveryErrors(snap.Targets)
}

func countDeliveryErrors(targets []TargetStatus) int {
	n := 0
	for _, t := range targets {
		if t.Status == TargetFailing || t.Status == TargetMisconfigured {
			n++
		}
	}
	return n
}
