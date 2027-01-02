// Package launchsvc is the transport of the socket the launcher calls: its
// bind and guarded cleanup, the accept loop with its two caps (connections whose
// request is not read yet, and starts being answered), the peer credentials, and
// one framed request and its reply per connection. The Manager's IPC server is
// its Handler.
//
// The launcher transport imports neither the Manager nor a role: the Manager
// is its Handler, and it knows only the wire (api, bundle) and the files it
// guards (fsguard).
package launchsvc
