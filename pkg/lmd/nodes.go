package lmd

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

var reNodeAddress = regexp.MustCompile(`^(https?)?(://)?(.*?)(:(\d+))?(/.*)?$`)

// Nodes is the cluster management object.
type Nodes struct {
	noCopy           noCopy
	lock             *RWMutex
	httpClient       *http.Client
	waitGroupInit    *sync.WaitGroup
	shutdownChannel  chan bool
	lmd              *Daemon
	stopChannel      chan bool
	nodeBackends     map[string][]string
	thisNode         *NodeAddress
	ID               string
	nodeAddresses    NodeAddressList
	onlineNodes      NodeAddressList
	assignedBackends []string
	backends         []string
	heartbeatTimeout int
	loopInterval     int
}

// NodeAddress contains the ip of a node (plus url/port, if necessary).
type NodeAddress struct {
	id   string
	ip   string
	url  string
	port int
	isMe bool
}

// String returns the node address.
// If the node has been discovered, its id is prepended.
func (a *NodeAddress) String() string {
	addr := fmt.Sprintf("%s:%d", a.ip, a.port)
	if a.id != "" {
		return fmt.Sprintf("[%s] %s", a.id, addr)
	}

	return addr
}

// NodeAddressList is a list of nodeaddresses.
type NodeAddressList []*NodeAddress

// String returns the stringified node address list.
func (a *NodeAddressList) String() string {
	str := make([]string, 0, len(*a))
	for _, l := range *a {
		str = append(str, l.String())
	}
	sort.Strings(str)

	return strings.Join(str, ",")
}

// NewNodes creates a new cluster manager.
func NewNodes(lmd *Daemon, addresses []string, listen string) *Nodes {
	node := &Nodes{
		waitGroupInit:   lmd.waitGroupInit,
		shutdownChannel: lmd.shutdownChannel,
		stopChannel:     make(chan bool),
		nodeBackends:    make(map[string][]string),
		lock:            NewRWMutex("nodes"),
		lmd:             lmd,
	}
	tlsConfig := getMinimalTLSConfig(lmd.Config)
	node.httpClient = NewLMDHTTPClient(tlsConfig, "", time.Duration(lmd.Config.ConnectTimeout)*time.Second)
	for i := range lmd.Config.Connections {
		node.backends = append(node.backends, lmd.Config.Connections[i].ID)
	}
	partsListen := reNodeAddress.FindStringSubmatch(listen)
	for _, address := range addresses {
		parts := reNodeAddress.FindStringSubmatch(address)
		nodeAddress := &NodeAddress{}
		var ipAddress, port, url string
		if parts[1] != "" && parts[2] != "" { // "http", "://"
			// HTTP address
			ipAddress = parts[3]
			port = parts[5]
			if port == "" {
				port = partsListen[5]
			}
			url = address
		} else {
			// IP or TCP address
			ipAddress = parts[3]
			port = parts[5]
			if port == "" {
				port = partsListen[5]
			}
			url = partsListen[1] + partsListen[2] // "http://"
			url += ipAddress + ":" + port
		}
		if url[len(url)-1] != '/' {
			url += "/" // url must end in a slash
		}
		nodeAddress.ip = ipAddress
		nodeAddress.port, _ = strconv.Atoi(port)
		nodeAddress.url = url
		for _, otherNodeAddress := range node.nodeAddresses {
			if otherNodeAddress.url == nodeAddress.url {
				lmd.cleanFatalf("Duplicate node url: %s", nodeAddress.url)
			}
		}
		node.nodeAddresses = append(node.nodeAddresses, nodeAddress)
	}

	// Cluster mode requires the shared secret: unauthenticated pings would let
	// any process on the network spoof node identities and backend assignments.
	if len(node.nodeAddresses) > 1 && lmd.Config.ClusterAuth == "" {
		lmd.cleanFatalf("cluster mode requires a ClusterAuth shared secret on all cluster nodes")
	}

	return node
}

// IsClustered checks if cluster mode is enabled.
func (n *Nodes) IsClustered() bool {
	return len(n.nodeAddresses) > 1
}

// Node returns the NodeAddress object for the specified node id.
func (n *Nodes) Node(nodeID string) *NodeAddress {
	var nodeAddress NodeAddress
	for _, otherNodeAddress := range n.nodeAddresses {
		if otherNodeAddress.id != "" && otherNodeAddress.id == nodeID {
			nodeAddress = *otherNodeAddress

			break
		}
	}
	if nodeAddress.id == "" {
		// Not found
		nodeAddress.id = nodeID
	}

	return &nodeAddress
}

// Initialize generates the node's identifier and identifies this node.
// In single mode, it starts all peers.
// In cluster mode, the peers are started later, while the loop is running.
func (n *Nodes) Initialize(ctx context.Context) {
	// Default values
	if n.loopInterval == 0 {
		n.loopInterval = 10
	}
	if n.heartbeatTimeout == 0 {
		n.heartbeatTimeout = 3
	}

	// Generate identifier
	ownIdentifier := &n.ID
	*ownIdentifier = strconv.FormatInt(time.Now().Unix(), 10)
	*ownIdentifier += ":" + generateUUID()

	// Wait for own listener(s) to initialize
	n.waitGroupInit.Wait()

	// Start all peers in single mode
	if !n.IsClustered() {
		for _, peer := range n.lmd.peerMap.Peers() {
			if peer.paused.Load() {
				peer.Start(ctx)
			}
		}
	}

	// Send first ping (detect own ip) and wait for it to finish
	// This needs to be done before the loop is started.
	if n.IsClustered() {
		n.checkNodeAvailability(ctx)
	}
}

// Start starts the loop that periodically checks which nodes are online.
// Does nothing in single mode.
func (n *Nodes) Start(ctx context.Context) {
	// Do nothing in single mode
	if !n.IsClustered() {
		return
	}

	// Start loop in background
	go func() {
		defer n.lmd.logPanicExit()
		n.loop(ctx)
	}()
}

// Stop stops the loop.
// Partner nodes won't be pinged automatically anymore.
func (n *Nodes) Stop() {
	n.stopChannel <- true
}

// loop triggers periodic checks until stopped.
func (n *Nodes) loop(ctx context.Context) {
	interval := n.loopInterval
	ticker := time.NewTicker(time.Duration(interval) * time.Second)
	for {
		select {
		case <-n.shutdownChannel:
			ticker.Stop()

			return
		case <-n.stopChannel:
			ticker.Stop()

			return
		case <-ticker.C:
			n.checkNodeAvailability(ctx)
		}
	}
}

// checkNodeAvailability pings all partner nodes to determine which ones are online.
// When called for the first time during initialization, it also identifies this node.
func (n *Nodes) checkNodeAvailability(ctx context.Context) {
	// Send ping to all nodes
	// First ping (initializing) detects and assigns own address.
	waitGroup := sync.WaitGroup{}
	ownIdentifier := n.ID
	if ownIdentifier == "" {
		panic("not initialized")
	}
	var newOnlineNodes NodeAddressList
	initializing := n.thisNode == nil
	if !initializing {
		newOnlineNodes = append(newOnlineNodes, n.thisNode)
	}
	redistribute := false
	for _, node := range n.nodeAddresses {
		if !initializing && node.isMe {
			// Skip this node unless we're initializing
			continue
		}
		requestData := make(map[string]any)
		requestData["identifier"] = ownIdentifier
		requestData["peers"] = strings.Join(n.nodeBackends[node.id], ";")
		requestData["authnonce"] = generateUUID()
		log.Tracef("pinging node %s...", node)
		waitGroup.Add(1)
		go func(waitGroup *sync.WaitGroup, node *NodeAddress) {
			defer n.lmd.logPanicExit()
			isOnline, forceRedistribute := n.sendPing(ctx, node, initializing, requestData)
			if forceRedistribute {
				redistribute = true
			}
			if isOnline {
				n.lock.Lock()
				newOnlineNodes = append(newOnlineNodes, node)
				n.lock.Unlock()
			}
			waitGroup.Done()
		}(&waitGroup, node)
	}
	// Handle timeout
	timeout := n.heartbeatTimeout
	if waitTimeout(ctx, &waitGroup, time.Duration(timeout)*time.Second) {
		// Not all nodes have responded, but that's ok
		log.Tracef("node timeout")
		if initializing && n.thisNode == nil {
			// This node has not responded
			// This is an error. At this point, we don't know who we are.
			// This could happen if our ip is missing from the config
			// or if the local firewall is blocking traffic.
			panic("timeout while initializing nodes (own ip missing from config?)")
		}
	}

	// Redistribute backends
	needRedistribute := false
	n.lock.RLock()
	if redistribute || n.onlineNodes.String() != newOnlineNodes.String() {
		needRedistribute = true
	}
	n.lock.RUnlock()
	if needRedistribute {
		n.lock.Lock()
		n.onlineNodes = newOnlineNodes
		n.lock.Unlock()
		n.redistribute(ctx)
	}
}

// redistribute assigns the peers to the available nodes.
// It starts peers assigned to this node and stops other peers.
func (n *Nodes) redistribute(ctx context.Context) {
	// Nodes and backends
	numberBackends := len(n.backends)
	ownIndex, nodeOnline, numberAllNodes, numberAvailableNodes := n.getOnlineNodes()
	allNodes := n.nodeAddresses
	log.Infof("redistributing peers within cluster, %d/%d nodes online", numberAvailableNodes, numberAllNodes)

	// Assign items to nodes
	assignedNumberBackends := make([]int, numberAllNodes) // for each node
	if numberAvailableNodes >= numberBackends {
		// No node has more than one backend
		for i := range allNodes {
			if !nodeOnline[i] {
				continue
			}
			assignedNumberBackends[i] = 1
		}
	} else {
		for idx := range allNodes {
			if !nodeOnline[idx] {
				continue
			}
			numberPerNode := numberBackends / numberAvailableNodes
			if numberBackends%numberAvailableNodes != 0 {
				numberPerNode++
			}
			assignedNumberBackends[idx] = numberPerNode
		}
	}

	// List backends that we're responsible for
	assignedBackends := make([][]string, numberAllNodes) // for each node
	nodeBackends := make(map[string][]string)
	distributedCount := 0
	for idx, number := range assignedNumberBackends {
		if number <= 0 {
			continue
		}
		list := make([]string, 0)
		for j := range number {
			if len(n.backends) > distributedCount+j {
				if n.backends[distributedCount+j] != "" {
					list = append(list, n.backends[distributedCount+j])
				}
			}
		}
		distributedCount += number
		assignedBackends[idx] = list
		id := allNodes[idx].id
		nodeBackends[id] = list
	}
	n.nodeBackends = nodeBackends
	ourBackends := assignedBackends[ownIndex]

	n.updateBackends(ctx, ourBackends)
}

func (n *Nodes) updateBackends(ctx context.Context, ourBackends []string) {
	// append sub peers
	for _, peer := range n.lmd.peerMap.Peers() {
		if peer.parentID == "" {
			continue
		}
		if slices.Contains(ourBackends, peer.parentID) {
			ourBackends = append(ourBackends, peer.ID)
		}
	}

	// Determine backends this node is now (not anymore) responsible for
	var addBackends []string
	var rmvBackends []string
	for _, backend := range n.backends {
		// Check if assigned now
		assignedNow := false
		for _, newBackend := range ourBackends {
			if newBackend == backend {
				assignedNow = true
			}
		}

		// Check if assigned previously
		assignedBefore := false
		for _, oldBackend := range n.assignedBackends {
			if oldBackend == backend {
				assignedBefore = true
			}
		}

		// Compare
		if assignedNow && !assignedBefore {
			addBackends = append(addBackends, backend)
		} else if assignedBefore && !assignedNow {
			rmvBackends = append(rmvBackends, backend)
		}
	}

	// Store assigned backends
	n.assignedBackends = ourBackends

	// Start/stop backends
	for _, oldBackend := range rmvBackends {
		peer := n.lmd.peerMap.Get(oldBackend)
		peer.Stop()
		peer.data.Store(nil)
	}
	for _, newBackend := range addBackends {
		peer := n.lmd.peerMap.Get(newBackend)
		peer.Start(ctx)
	}
}

func (n *Nodes) getOnlineNodes() (ownIndex int, nodeOnline []bool, numberAllNodes, numberAvailableNodes int) {
	allNodes := n.nodeAddresses
	numberAllNodes = len(allNodes)
	numberAvailableNodes = 0
	nodeOnline = make([]bool, numberAllNodes)
	ownIndex = -1
	n.lock.RLock()
	defer n.lock.RUnlock()
	for idx, node := range allNodes {
		isOnline := false
		for _, otherNode := range n.onlineNodes {
			if otherNode.url == node.url {
				isOnline = true
			}
		}
		if node.isMe {
			ownIndex = idx
		}
		if isOnline {
			nodeOnline[idx] = true
			numberAvailableNodes++
		}
	}

	return ownIndex, nodeOnline, numberAllNodes, numberAvailableNodes
}

// IsOurBackend checks if backend is managed by this node.
func (n *Nodes) IsOurBackend(backend string) bool {
	if !n.lmd.nodeAccessor.IsClustered() {
		return true
	}

	return slices.Contains(n.assignedBackends, backend)
}

// SendQuery sends a query to a node.
// It will be sent as http request; name is the api function to be called.
// The returned data will be passed to the callback.
func (n *Nodes) SendQuery(ctx context.Context, node *NodeAddress, name string, parameters map[string]any, callback func(any)) error {
	// Prepare request data
	requestData := make(map[string]any)
	maps.Copy(requestData, parameters)
	requestData["_name"] = name // requested function

	// Encode request data
	contentType := "application/json"
	rawRequest, err := json.Marshal(requestData)
	if err != nil {
		return fmt.Errorf("json: %w", err)
	}

	// Send node request
	if node.url == "" {
		n.lmd.cleanFatalf("uninitialized node address provided to SendQuery %s", node.id)
	}
	url := node.url + "query"
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewBuffer(rawRequest))
	req.Header.Set("Content-Type", contentType)
	res, err := n.httpClient.Do(req)
	if err != nil {
		log.Debugf("error sending query (%s) to node (%s): %s", name, node, err.Error())

		return fmt.Errorf("httpclient: %w", err)
	}

	// Read response data (size-bounded: partner responses are untrusted input)
	defer res.Body.Close()
	decoder := json.NewDecoder(io.LimitReader(res.Body, int64(MaxJSONResponseSize)))
	var responseData any
	if err := decoder.Decode(&responseData); err != nil {
		// Parsing response failed
		log.Tracef("%s", err.Error())

		return fmt.Errorf("decoder.Decode: %w", err)
	}

	// Abort on error
	if res.StatusCode != http.StatusOK {
		var err error
		m, _ := responseData.(map[string]any)
		if v, ok := m["error"]; ok {
			err = fmt.Errorf("%v", v)
		} else {
			err = fmt.Errorf("node request failed: %s (code %d)", name, res.StatusCode)
		}
		log.Tracef("%s", err.Error())

		return err
	}

	// Trigger callback
	go func() {
		defer n.lmd.logPanicExit()
		log.Tracef("calling callback for query (%s)", name)
		callback(responseData)
	}()

	return nil
}

func generateUUID() (uuid string) {
	byteList := make([]byte, 16)
	if _, err := rand.Read(byteList); err != nil {
		log.Errorf("rand failed: %s", err.Error())

		return uuid
	}

	uuid = fmt.Sprintf("%X-%X-%X-%X-%X", byteList[0:4], byteList[4:6], byteList[6:8], byteList[8:10], byteList[10:])

	return uuid
}

// clusterAuthSignature signs the ping response fields with the shared cluster
// secret, so a node proves it without sending the secret over the wire.
func clusterAuthSignature(secret, nonce, identifier string, peers []string) string {
	mac := hmac.New(sha256.New, []byte(secret))
	fmt.Fprintf(mac, "%s\n%s\n%s", nonce, identifier, strings.Join(peers, ";"))

	return hex.EncodeToString(mac.Sum(nil))
}

func (n *Nodes) sendPing(ctx context.Context, node *NodeAddress, initializing bool, requestData map[string]any) (isOnline, forceRedistribute bool) {
	done := make(chan bool)
	ownIdentifier := n.ID
	err := n.SendQuery(ctx, node, "ping", requestData, func(responseData any) {
		defer func() { done <- true }()
		// Parse response
		dataMap, ok := responseData.(map[string]any)
		log.Tracef("got response from %s", node)
		if !ok {
			return
		}

		// Reject unauthenticated responses: a forged ping would register the rogue identity
		// and its claimed backends, triggering backend redistribution and query fan-out.
		// The response must carry an HMAC of (nonce, identifier, peers) with the shared
		// cluster secret; a fresh nonce per ping cycle also rejects replayed signatures.
		nonce := interface2stringNoDedup(requestData["authnonce"])
		responseIdentifier := interface2stringNoDedup(dataMap["identifier"])
		responsePeers := make([]string, 0)
		for _, id := range interface2interfaceList(dataMap["peers"]) {
			responsePeers = append(responsePeers, interface2stringNoDedup(id))
		}
		expected := clusterAuthSignature(n.lmd.Config.ClusterAuth, nonce, responseIdentifier, responsePeers)
		if !hmac.Equal([]byte(interface2stringNoDedup(dataMap["authsig"])), []byte(expected)) {
			log.Warnf("rejecting ping response from node %s: missing or invalid cluster auth", node)

			return
		}

		// Node id
		if node.id == "" {
			node.id = responseIdentifier
		} else if node.id != responseIdentifier {
			log.Infof("partner node %s restarted", node)
			delete(n.nodeBackends, node.id)
			node.id = responseIdentifier
			forceRedistribute = true
		}

		// check version
		versionMismatch := false
		if _, exists := dataMap["version"]; !exists {
			versionMismatch = true
		} else {
			v := interface2stringNoDedup(dataMap["version"])
			if v != Version() {
				versionMismatch = true
			}
		}
		if versionMismatch {
			log.Debugf("version mismatch with node %s, deactivating", node)
			forceRedistribute = true
			delete(n.nodeBackends, node.id)
		}

		// Check whose response it is
		if responseIdentifier == ownIdentifier {
			// This node
			if initializing {
				n.thisNode = node
				node.isMe = true
				isOnline = true
				log.Debugf("identified this node as %s", node)
			}
		} else if !versionMismatch {
			// Partner node
			isOnline = true
			log.Tracef("discovered partner node: %s", node)

			// receive and update remote peer list
			if _, exists := dataMap["peers"]; exists && dataMap["peers"] != nil {
				peers := interface2interfaceList(dataMap["peers"])
				nodeList := []string{}
				for _, id := range peers {
					nodeList = append(nodeList, interface2stringNoDedup(id))
				}
				n.nodeBackends[node.id] = nodeList
			}
		}
	})
	if err != nil {
		log.Debugf("node sendquery failed: %e", err)

		return false, false
	}

	<-done

	return isOnline, forceRedistribute
}
