package updater

import (
	"cmp"
	"context"
	"fmt"
	"log/slog"
	"strings"
	"time"

	mobyClient "github.com/moby/moby/client"

	kit "kit.getarcane.app"
	"kit.getarcane.app/docker/compat"
	"kit.getarcane.app/updater"
	"kit.getarcane.app/updater/labels"
	"kit.getarcane.app/updater/refs"

	dockerInternal "getarcane.dev/arcane/v3/internal/docker"
	"getarcane.dev/arcane/v3/internal/imageupdate"
	libpodman "getarcane.dev/arcane/v3/pkg/podman"
	"getarcane.dev/types/v3"
)

const (
	quadletPullProgress    = 35
	quadletRestartProgress = 75
)

// updateQuadletContainer applies a manual image update to a quadlet-managed container by pulling
// its image and restarting the verified systemd unit. handled is false when the container is not
// quadlet-managed, in which case the caller keeps the normal updater path.
func (s *UpdaterService) updateQuadletContainer(ctx context.Context, containerID, activityID string) (out *types.UpdaterResult, handled bool, err error) {
	if s.deps.Podman == nil {
		return nil, false, nil
	}

	inspectResult, inspectErr := s.inspectUpdateContainer(ctx, containerID)
	if inspectErr != nil {
		// Leave lookup failures to the normal updater, which reports them with its usual status.
		return nil, false, nil
	}
	inspect := inspectResult.Container
	containerLabels := kit.FromPtr(inspect.Config).Labels
	unit := types.QuadletUnit(containerLabels)
	if unit == "" {
		return nil, false, nil
	}

	containerName := cmp.Or(strings.TrimPrefix(inspect.Name, "/"), containerID)
	oldImage := inspect.Image
	finish := func(result *types.UpdaterResult) (*types.UpdaterResult, bool, error) {
		s.logResultItems(ctx, result)
		return result, true, nil
	}

	switch {
	case !kit.FromPtr(inspect.State).Running:
		return finish(quadletUpdateResult(containerID, containerName, types.UpdaterStatusSkipped, "", oldImage, "quadlet unit "+unit+" is not running; start it to apply the update", false))
	case labels.IsArcaneContainer(containerLabels):
		return finish(quadletUpdateResult(containerID, containerName, types.UpdaterStatusSkipped, "", oldImage, "Arcane cannot restart its own quadlet; update it from the host", false))
	}

	imageRef := refs.PullableImageRef(inspect.Image, kit.FromPtr(inspect.Config).Image, nil)
	if imageRef == "" {
		return finish(quadletUpdateResult(containerID, containerName, types.UpdaterStatusSkipped, "", oldImage, "container image reference is not pullable", false))
	}
	if reason := s.quadletTagUpdateReason(ctx, containerID); reason != "" {
		return finish(quadletUpdateResult(containerID, containerName, types.UpdaterStatusSkipped, imageRef, oldImage, reason, true))
	}

	s.appendAutoUpdateActivityMessage(ctx, activityID, "Pulling "+imageRef+" for quadlet unit "+unit, "Pulling updated image", quadletPullProgress)
	if pullErr := s.PullImage(ctx, imageRef, nil); pullErr != nil {
		return finish(quadletErrorResult(containerID, containerName, imageRef, oldImage, "pull failed", pullErr))
	}
	pulled, imageErr := s.inspectUpdateImage(ctx, imageRef)
	if imageErr != nil {
		return finish(quadletUpdateResult(containerID, containerName, types.UpdaterStatusFailed, imageRef, oldImage, "inspect pulled image: "+imageErr.Error(), true))
	}
	if pulled.ID != "" && pulled.ID == oldImage {
		s.clearQuadletPendingRecords(ctx, containerID, imageRef)
		return finish(quadletUpdateResult(containerID, containerName, types.UpdaterStatusUpToDate, imageRef, oldImage, "", false))
	}

	s.appendAutoUpdateActivityMessage(ctx, activityID, "Restarting quadlet unit "+unit, "Restarting quadlet unit", quadletRestartProgress)
	restarted, restartErr := s.deps.Podman.ContainerUnitAction(ctx, containerID, libpodman.Systemd.Restart)
	if restartErr != nil {
		return finish(quadletErrorResult(containerID, containerName, imageRef, oldImage, "restart failed", restartErr))
	}
	if !restarted {
		return finish(quadletUpdateResult(containerID, containerName, types.UpdaterStatusFailed, imageRef, oldImage, "container is not managed by a verified quadlet unit", true))
	}
	if verifyErr := s.verifyQuadletRestart(ctx, containerName, oldImage, pulled.ID); verifyErr != nil {
		return finish(quadletUpdateResult(containerID, containerName, types.UpdaterStatusFailed, imageRef, oldImage, "restart did not replace the container image: "+verifyErr.Error(), true))
	}

	s.clearQuadletPendingRecords(ctx, containerID, imageRef)
	if notifyErr := s.Notify(ctx, updater.Notification{
		ContainerID:   containerID,
		ContainerName: containerName,
		ImageRef:      imageRef,
		OldImage:      oldImage,
		NewImage:      imageRef,
	}); notifyErr != nil {
		slog.WarnContext(ctx, "failed to send quadlet update notification", "containerId", containerID, "unit", unit, "error", notifyErr)
	}

	return finish(quadletUpdateResult(containerID, containerName, types.UpdaterStatusUpdated, imageRef, oldImage, "", true))
}

func (s *UpdaterService) inspectUpdateContainer(ctx context.Context, containerID string) (mobyClient.ContainerInspectResult, error) {
	return s.deps.Docker.Call(ctx, dockerInternal.TimeoutContainer, func(ctx context.Context, dockerClient *mobyClient.Client) (mobyClient.ContainerInspectResult, error) {
		return compat.ContainerInspectWithCompatibility(ctx, dockerClient, containerID, mobyClient.ContainerInspectOptions{})
	})
}

func (s *UpdaterService) inspectUpdateImage(ctx context.Context, imageRef string) (mobyClient.ImageInspectResult, error) {
	return s.deps.Docker.Call(ctx, dockerInternal.TimeoutImage, func(ctx context.Context, dockerClient *mobyClient.Client) (mobyClient.ImageInspectResult, error) {
		return dockerClient.ImageInspect(ctx, imageRef)
	})
}

// verifyQuadletRestart waits for the unit's recreated container to use the pulled image. A systemd
// restart can return before Podman has replaced the container, so a short bounded poll avoids both
// a false success and a false failure.
func (s *UpdaterService) verifyQuadletRestart(ctx context.Context, containerName, oldImage, newImage string) error {
	deadline := time.Now().Add(10 * time.Second)
	var lastErr error
	for {
		inspected, err := s.inspectUpdateContainer(ctx, containerName)
		switch {
		case err != nil:
			lastErr = err
		case inspected.Container.Image != "" && inspected.Container.Image != oldImage && (newImage == "" || inspected.Container.Image == newImage):
			return nil
		default:
			lastErr = fmt.Errorf("container still runs image %q", inspected.Container.Image)
		}
		if time.Now().After(deadline) {
			return lastErr
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(500 * time.Millisecond):
		}
	}
}

// quadletTagUpdateReason reports why a pending tag update cannot be applied by pulling the current
// reference. A quadlet's Image= line must change before a new tag can take effect.
func (s *UpdaterService) quadletTagUpdateReason(ctx context.Context, containerID string) string {
	var record imageupdate.ImageUpdateRecord
	err := s.deps.DB.WithContext(ctx).
		Where("container_id = ? AND project_id = ? AND has_update = ?", containerID, "", true).
		Order("check_time DESC").
		First(&record).Error
	if err != nil || !record.IsTagUpdate() {
		return ""
	}
	return "quadlet image tag change requires editing the quadlet file"
}

func (s *UpdaterService) clearQuadletPendingRecords(ctx context.Context, containerID, imageRef string) {
	records, err := s.PendingImageUpdates(ctx)
	if err != nil {
		slog.WarnContext(ctx, "failed to load quadlet update records to clear", "containerId", containerID, "error", err)
		return
	}
	normalized := refs.NormalizeImageUpdateRef(imageRef)
	for _, record := range records {
		if record.ContainerID != "" && record.ContainerID != containerID {
			continue
		}
		if normalized != "" && refs.NormalizeImageUpdateRef(record.NewImageRef()) != normalized {
			continue
		}
		if clearErr := s.ClearImageUpdateRecord(ctx, record); clearErr != nil {
			slog.WarnContext(ctx, "failed to clear applied quadlet update record", "containerId", containerID, "imageRef", imageRef, "error", clearErr)
		}
	}
}

func quadletErrorResult(containerID, containerName, imageRef, oldImage, action string, err error) *types.UpdaterResult {
	_, blockedReason, blocked := strings.Cut(err.Error(), vulnerabilityGateBlockedPrefix)
	status := types.UpdaterStatusFailed
	message := action + ": " + err.Error()
	if blocked {
		status = types.UpdaterStatusBlocked
		message = action + ": " + blockedReason
	}
	return quadletUpdateResult(containerID, containerName, status, imageRef, oldImage, message, true)
}

func quadletUpdateResult(containerID, containerName, status, imageRef, oldImage, reason string, updateAvailable bool) *types.UpdaterResult {
	item := types.UpdaterResourceResult{
		ResourceID:      containerID,
		ResourceName:    containerName,
		ResourceType:    "container",
		Status:          status,
		Error:           reason,
		UpdateAvailable: updateAvailable,
		UpdateApplied:   status == types.UpdaterStatusUpdated,
	}
	if imageRef != "" {
		item.NewImages = map[string]string{"main": imageRef}
	}
	if oldImage != "" {
		item.OldImages = map[string]string{"main": oldImage}
	}

	out := &types.UpdaterResult{
		Items:   []types.UpdaterResourceResult{item},
		Checked: 1,
		Success: status != types.UpdaterStatusFailed && status != types.UpdaterStatusBlocked,
	}
	switch status {
	case types.UpdaterStatusUpdated:
		out.Updated = 1
		out.Restarted = 1
	case types.UpdaterStatusSkipped:
		out.Skipped = 1
	case types.UpdaterStatusFailed, types.UpdaterStatusBlocked:
		out.Failed = 1
	}
	return out
}
