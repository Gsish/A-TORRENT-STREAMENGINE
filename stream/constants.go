package stream

const (
	// MVP assumption: ~5 Mbps video
	BitrateBytesPerSec = 625000

	// How much future data to fetch
	WindowSeconds = 15
)
