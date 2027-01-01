package healthstate

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var t0 = time.Unix(1_800_000_000, 0)

func TestFirstStartBeginsAPeriod(t *testing.T) {
	dir := t.TempDir()
	tr, err := Open(dir, 10*time.Minute, t0)
	require.NoError(t, err)
	assert.Equal(t, State{ServiceSince: t0.Unix(), Restarts: 0, LastSeen: t0.Unix()}, tr.Snapshot())
	_, statErr := os.Stat(filepath.Join(dir, fileName))
	assert.NoError(t, statErr, "the record is on disk from the first start")
}

func TestARestartWithinGraceContinuesThePeriod(t *testing.T) {
	dir := t.TempDir()
	tr, _ := Open(dir, 10*time.Minute, t0)
	require.NoError(t, tr.Touch(t0.Add(time.Hour)))

	again, err := Open(dir, 10*time.Minute, t0.Add(time.Hour+9*time.Minute))
	require.NoError(t, err)
	assert.Equal(t, State{ServiceSince: t0.Unix(), Restarts: 1, LastSeen: t0.Add(time.Hour + 9*time.Minute).Unix()}, again.Snapshot())

	third, _ := Open(dir, 10*time.Minute, t0.Add(time.Hour+10*time.Minute))
	assert.Equal(t, 2, third.Snapshot().Restarts)
	assert.Equal(t, t0.Unix(), third.Snapshot().ServiceSince)
}

func TestALongerAbsenceStartsANewPeriod(t *testing.T) {
	dir := t.TempDir()
	tr, _ := Open(dir, 10*time.Minute, t0)
	require.NoError(t, tr.Touch(t0.Add(time.Hour)))

	back := t0.Add(time.Hour + 10*time.Minute + time.Second)
	again, err := Open(dir, 10*time.Minute, back)
	require.NoError(t, err)
	assert.Equal(t, State{ServiceSince: back.Unix(), Restarts: 0, LastSeen: back.Unix()}, again.Snapshot())
}

func TestTouchNeverMovesLastSeenBack(t *testing.T) {
	tr, _ := Open(t.TempDir(), time.Minute, t0)
	require.NoError(t, tr.Touch(t0.Add(30*time.Second)))
	require.NoError(t, tr.Touch(t0.Add(10*time.Second)))
	assert.Equal(t, t0.Add(30*time.Second).Unix(), tr.Snapshot().LastSeen)
}

func TestABadRecordStartsANewPeriodAndSaysWhy(t *testing.T) {
	for name, content := range map[string]string{
		"not json":            "{half",
		"from the future":     `{"serviceSince":1800000100,"restarts":4,"lastSeen":1800000200}`,
		"since after seen":    `{"serviceSince":1799999999,"restarts":4,"lastSeen":1799999000}`,
		"zero service period": `{"serviceSince":0,"restarts":4,"lastSeen":1799999990}`,
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			require.NoError(t, os.WriteFile(filepath.Join(dir, fileName), []byte(content), 0o600))
			tr, err := Open(dir, time.Hour, t0)
			if name == "not json" {
				assert.ErrorContains(t, err, "unreadable")
			} else {
				assert.NoError(t, err)
			}
			assert.Equal(t, State{ServiceSince: t0.Unix(), Restarts: 0, LastSeen: t0.Unix()}, tr.Snapshot())
		})
	}
}

func TestNoDirKeepsTheRecordInMemory(t *testing.T) {
	tr, err := Open("", time.Minute, t0)
	require.NoError(t, err)
	require.NoError(t, tr.Touch(t0.Add(time.Second)))
	assert.Equal(t, t0.Unix(), tr.Snapshot().ServiceSince)
}

func TestAnUnwritableDirStillGivesAUsableTracker(t *testing.T) {
	file := filepath.Join(t.TempDir(), "a-file")
	require.NoError(t, os.WriteFile(file, nil, 0o600))
	tr, err := Open(filepath.Join(file, "sub"), time.Minute, t0)
	assert.Error(t, err)
	require.NotNil(t, tr)
	assert.Equal(t, t0.Unix(), tr.Snapshot().ServiceSince)
}
