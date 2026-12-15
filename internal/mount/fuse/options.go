package fusemount

// Options configures a FUSE/WinFsp mount across Linux, macOS, and Windows.
type Options struct {
	AllowOther bool
	VolName    string   // volume label in Finder / Explorer (default "Hollow")
	Backend    string   // macOS: auto | fskit | kernel | smb | nfs
	ExtraOpts  []string // additional -o options passed through to FUSE
}
