package manager

import "time"

func init() {
	// Several tests start a manager with the same controllers.
	skipControllerNameValidation = true
	// A watch that can never sync, such as one on an API the server does
	// not serve, stops the manager within a test rather than after minutes.
	controllerCacheSyncTimeout = 5 * time.Second
}
