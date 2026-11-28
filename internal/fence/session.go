package fence

import "errors"

// HeldDevice is the node's device as Revoke and CheckSession use it.
type HeldDevice interface {
	Quiesce(fn func() error) error
	RekeyGen() uint64
	Rekey(gen uint64, cause error) error
}

// Revoke quiesces because LIO's PREEMPT AND ABORT drops this node's in-flight I/O; the rekey holds writes, so it runs outside.
func Revoke(dev HeldDevice, pr interface{ Preempt(uint64) error }, victim uint64) error {
	gen := dev.RekeyGen()
	err := dev.Quiesce(func() error { return pr.Preempt(victim) })
	if !errors.Is(err, ErrSessionUnregistered) || dev.Rekey(gen, err) != nil {
		return err
	}
	return dev.Quiesce(func() error { return pr.Preempt(victim) })
}

// CheckSession reports whether a lost session's rekey failed, which stops the node; err is why paths could not be probed.
func CheckSession(pr *PR, dev HeldDevice) (stopped bool, err error) {
	gen := dev.RekeyGen()
	lost, err := pr.SessionLost()
	if err != nil || !lost {
		return false, err
	}
	return dev.Rekey(gen, ErrSessionUnregistered) != nil, nil
}
