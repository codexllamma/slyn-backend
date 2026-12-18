package flipkart

import "slyn-sync/internal/config"

// New returns a default Flipkart Client for backwards compatibility.
func New() *Client {
	return NewClient(config.Config{
		FlipkartBaseURL: flipkartOrigin,
	})
}
