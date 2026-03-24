package raft

//
// this is an outline of the API that raft must expose to
// the service (or tester). see comments below for
// each of these functions for more details.
//
// rf = Make(...)
//   create a new Raft server.
// rf.Start(command interface{}) (index, term, isleader)
//   start agreement on a new log entry
// rf.GetState() (term, isLeader)
//   ask a Raft for its current term, and whether it thinks it is leader
// ApplyMsg
//   each time a new entry is committed to the log, each Raft peer
//   should send an ApplyMsg to the service (or tester)
//   in the same server.
//

import (
	
	"math/rand"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"../labrpc"
)

// import "bytes"
// import "../labgob"

//
// as each Raft peer becomes aware that successive log entries are
// committed, the peer should send an ApplyMsg to the service (or
// tester) on the same server, via the applyCh passed to Make(). set
// CommandValid to true to indicate that the ApplyMsg contains a newly
// committed log entry.
//
// in Lab 3 you'll want to send other kinds of messages (e.g.,
// snapshots) on the applyCh; at that point you can add fields to
// ApplyMsg, but set CommandValid to false for these other uses.
//
type ApplyMsg struct {
	CommandValid bool
	Command      interface{}
	CommandIndex int
}

//
// A Go object implementing a single Raft peer.
//
type RaftRole int

const (
	Leader RaftRole = 0
	Candidate RaftRole = 1
	Follower RaftRole = 2
)

type logEntry struct {
	Term int 
	Command interface{}
}

type Raft struct {
	mu        	sync.Mutex          // Lock to protect shared access to this peer's state
	me        	int                 // this peer's index into peers[]
	logs 	  	[]logEntry			// data structure to store logs
	dead      	int32               // set by Kill()
	peers     	[]*labrpc.ClientEnd // RPC end points of all peers
	role 		RaftRole
	votedFor 	int
	persister 	*Persister          // Object to hold this peer's persisted state
	nextIndex  	[]int				// nextIndex of all the Peers
	matchIndex 	[]int
	currentTerm int			
	commitIndex int					// Index in the logs which is commited
	applyCh 	chan ApplyMsg		// Channel to state machine
	lastApplied int 				// index of the logs until which the logs has been send to state machine 
	//
	// Logs


	lastHeartbeatTime time.Time

	electionTimeout time.Duration

	// Your data here (2A, 2B, 2C).
	// Look at the paper's Figure 2 for a description of what
	// state a Raft server must maintain.

}

// return currentTerm and whether this server
// believes it is the leader.
func (rf *Raft) GetState() (int, bool) {

	var term int
	var isleader bool
	term = rf.currentTerm
	isleader = rf.role == Leader 
	// Your code here (2A).
	return term, isleader
}

//
// save Raft's persistent state to stable storage,
// where it can later be retrieved after a crash and restart.
// see paper's Figure 2 for a description of what should be persistent.
//
func (rf *Raft) persist() {
	// Your code here (2C).
	// Example:
	// w := new(bytes.Buffer)
	// e := labgob.NewEncoder(w)
	// e.Encode(rf.xxx)
	// e.Encode(rf.yyy)
	// data := w.Bytes()
	// rf.persister.SaveRaftState(data)
}


//
// restore previously persisted state.
//
func (rf *Raft) readPersist(data []byte) {
	if (len(data) < 1) { // bootstrap without any state?
		return
	}
	// Your code here (2C).
	// Example:
	// r := bytes.NewBuffer(data)
	// d := labgob.NewDecoder(r)
	// var xxx
	// var yyy
	// if d.Decode(&xxx) != nil ||
	//    d.Decode(&yyy) != nil {
	//   error...
	// } else {
	//   rf.xxx = xxx
	//   rf.yyy = yyy
	// }
}




//
// example RequestVote RPC arguments structure.
// field names must start with capital letters!
//
type RequestVoteArgs struct {
	// Your data here (2A, 2B).
	CandiateTerm int
	CandidateId int
	LastLogIndex int
	LastLogTerm int
}

//
// example RequestVote RPC reply structure.
// field names must start with capital letters!
//
type RequestVoteReply struct {
	// Your data here (2A).
	Voted bool
	Term int
}

//
// example RequestVote RPC handler.
//
func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	// Your code here (2A, 2B).
	rf.mu.Lock()
	currentLastLogIndex := len(rf.logs) - 1
	currentLastLogTerm := rf.logs[len(rf.logs)-1].Term
	candidateTerm := args.CandiateTerm
	if rf.currentTerm < candidateTerm {
		rf.votedFor = -1
		rf.currentTerm = candidateTerm
		rf.role = Follower
	}

	
	if rf.currentTerm > candidateTerm || args.LastLogTerm < currentLastLogTerm || (args.LastLogTerm == currentLastLogTerm && args.LastLogIndex < currentLastLogIndex) {
		reply.Term = rf.currentTerm
		reply.Voted = false
	}else if rf.votedFor == -1 || rf.votedFor == args.CandidateId {
		reply.Voted = true
		reply.Term = rf.currentTerm
		rf.votedFor = args.CandidateId
		rf.role = Follower
		rf.electionTimeout = time.Duration(150 + rand.Intn(150)) * time.Millisecond
		rf.lastHeartbeatTime = time.Now()
	}else
	{
		reply.Voted = false
		reply.Term = rf.currentTerm
	}

	rf.mu.Unlock()

}

type AppendEntriesArgs struct {
	CurrentTerm int
	LeaderId int
	PrevLogIndex int
	PrevLogTerm int
	Entries 	[]logEntry
	LeaderCommit int

}
type AppendEntriesReply struct {
	Success bool
	Term int
}

func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	rf.mu.Lock()
	reply.Term = rf.currentTerm
	reply.Success = false
	if rf.currentTerm < args.CurrentTerm {
		rf.role = Follower
		rf.votedFor = -1
		rf.currentTerm = args.CurrentTerm
		rf.electionTimeout =   time.Duration((150 + rand.Intn(150))) * time.Millisecond
		rf.lastHeartbeatTime = time.Now()

	}else if rf.currentTerm == args.CurrentTerm {
		rf.role = Follower
		rf.electionTimeout =   time.Duration((150 + rand.Intn(150))) * time.Millisecond
		rf.lastHeartbeatTime = time.Now()

	}else 
	{	
		rf.mu.Unlock()
		return
	}

	
	// check for the prev index
	if len(rf.logs) <= args.PrevLogIndex || rf.logs[args.PrevLogIndex].Term != args.PrevLogTerm {
		rf.mu.Unlock()
		return
	}
	reply.Success = true
	index := args.PrevLogIndex + 1
	for i, ele := range args.Entries {
		if i + index >= len(rf.logs) {
			rf.logs = append(rf.logs, ele)
		}else 
		{
			if rf.logs[index + i].Term != ele.Term {
				rf.logs = rf.logs[:index + i]
				rf.logs = append(rf.logs, ele)
			}
		}
	}
	if args.LeaderCommit > rf.commitIndex {
		rf.commitIndex = min(args.LeaderCommit, len(rf.logs) - 1)
	}
	
	rf.mu.Unlock()
}


//
// example code to send a RequestVote RPC to a server.
// server is the index of the target server in rf.peers[].
// expects RPC arguments in args.
// fills in *reply with RPC reply, so caller should
// pass &reply.
// the types of the args and reply passed to Call() must be
// the same as the types of the arguments declared in the
// handler function (including whether they are pointers).
//
// The labrpc package simulates a lossy network, in which servers
// may be unreachable, and in which requests and replies may be lost.
// Call() sends a request and waits for a reply. If a reply arrives
// within a timeout interval, Call() returns true; otherwise
// Call() returns false. Thus Call() may not return for a while.
// A false return can be caused by a dead server, a live server that
// can't be reached, a lost request, or a lost reply.
//
// Call() is guaranteed to return (perhaps after a delay) *except* if the
// handler function on the server side does not return.  Thus there
// is no need to implement your own timeouts around Call().
//
// look at the comments in ../labrpc/labrpc.go for more details.
//
// if you're having trouble getting RPC to work, check that you've
// capitalized all field names in structs passed over RPC, and
// that the caller passes the address of the reply struct with &, not
// the struct itself.
//
func (rf *Raft) sendRequestVote(server int, args *RequestVoteArgs, reply *RequestVoteReply) bool {
	ok := rf.peers[server].Call("Raft.RequestVote", args, reply)
	return ok
}


//
// the service using Raft (e.g. a k/v server) wants to start
// agreement on the next command to be appended to Raft's log. if this
// server isn't the leader, returns false. otherwise start the
// agreement and return immediately. there is no guarantee that this
// command will ever be committed to the Raft log, since the leader
// may fail or lose an election. even if the Raft instance has been killed,
// this function should return gracefully.
//
// the first return value is the index that the command will appear at
// if it's ever committed. the second return value is the current
// term. the third return value is true if this server believes it is
// the leader.
//
func (rf *Raft) Start(command interface{}) (int, int, bool) {
	rf.mu.Lock()
	
	index := -1
	term := rf.currentTerm
	isLeader := rf.role == Leader
	
	// Your code here (2B).
	if isLeader {
		index = len(rf.logs)
		rf.logs = append(rf.logs, logEntry{rf.currentTerm, command})
		rf.matchIndex[rf.me] = len(rf.logs) - 1
	}
	
	rf.mu.Unlock()
	return index, term, isLeader
}

//
// the tester doesn't halt goroutines created by Raft after each test,
// but it does call the Kill() method. your code can use killed() to
// check whether Kill() has been called. the use of atomic avoids the
// need for a lock.
//
// the issue is that long-running goroutines use memory and may chew
// up CPU time, perhaps causing later tests to fail and generating
// confusing debug output. any goroutine with a long-running loop
// should call killed() to check whether it should stop.
//
func (rf *Raft) Kill() {
	atomic.StoreInt32(&rf.dead, 1)
	// Your code here, if desired.
}

func (rf *Raft) killed() bool {
	z := atomic.LoadInt32(&rf.dead)
	return z == 1
}

//
// the service or tester wants to create a Raft server. the ports
// of all the Raft servers (including this one) are in peers[]. this
// server's port is peers[me]. all the servers' peers[] arrays
// have the same order. persister is a place for this server to
// save its persistent state, and also initially holds the most
// recent saved state, if any. applyCh is a channel on which the
// tester or service expects Raft to send ApplyMsg messages.
// Make() must return quickly, so it should start goroutines
// for any long-running work.
func (rf *Raft) updateCommitIndex() {
	rf.mu.Lock()
	arr := make([]int, len(rf.peers))
	for i := 0; i < len(rf.peers); i++ {
		if i == rf.me {
			arr[i] = len(rf.logs) - 1
		}else 
		{
			arr[i] = rf.matchIndex[i]
		}
	}
	sort.Ints(arr)

	medianIndex := arr[len(rf.peers)/2]
	if medianIndex > rf.commitIndex && rf.logs[medianIndex].Term == rf.currentTerm {
		rf.commitIndex = medianIndex
	}
	rf.mu.Unlock()
}


func (rf *Raft) sendHeartBeat(server int) {
	args := AppendEntriesArgs{}
	reply := AppendEntriesReply{}
	rf.mu.Lock()
	args.CurrentTerm = rf.currentTerm
	args.LeaderId = rf.me
	args.LeaderCommit = rf.commitIndex
	args.PrevLogIndex = rf.nextIndex[server] - 1
	args.PrevLogTerm = rf.logs[args.PrevLogIndex].Term

	for i := rf.nextIndex[server]; i < len(rf.logs); i++ {
		args.Entries = append(args.Entries, rf.logs[i])
	}

	rf.mu.Unlock()
	
	ok := rf.peers[server].Call("Raft.AppendEntries", &args, &reply)
	
	rf.mu.Lock()
	if ok {
		if reply.Term > rf.currentTerm {
			rf.currentTerm = reply.Term
			rf.role = Follower
			rf.votedFor = -1
		}else if reply.Success == false {
			rf.nextIndex[server]--		//it will never get below 1, because all of the server have the same term log at index 0
		}else {
			newMatch := args.PrevLogIndex + len(args.Entries)
			nextIndex := newMatch + 1
			if newMatch > rf.matchIndex[server] {
				rf.matchIndex[server] = newMatch
			}

			if nextIndex > rf.nextIndex[server] {
				rf.nextIndex[server] = nextIndex
			}
			
			rf.mu.Unlock()
			rf.updateCommitIndex()
			rf.mu.Lock()
		}
	}else 
	{
		//fmt.Println("Network error or server is dead.")
	}
	rf.mu.Unlock()

}

func (rf *Raft) initializeIndex() {
	rf.mu.Lock()
	for i := 0; i < len(rf.peers); i++ {
		rf.nextIndex[i] = 1
		rf.matchIndex[i] = 0
	}
	rf.mu.Unlock()
}
func (rf *Raft) reinitializeIndex() {
	rf.mu.Lock()
	for i := 0; i < len(rf.peers); i++ {
		rf.nextIndex[i] = len(rf.logs) 
		rf.matchIndex[i] = 0
	}
	rf.mu.Unlock()
}

func (rf *Raft) sendToStateMachine() {
	rf.mu.Lock()
	for !rf.killed() {
		rf.mu.Unlock()
		time.Sleep(10 * time.Millisecond)
		rf.mu.Lock()
		msgs := []ApplyMsg{}
		for rf.commitIndex > rf.lastApplied {
			rf.lastApplied++
			msgs = append(msgs, ApplyMsg{
				CommandValid: true,
				Command: rf.logs[rf.lastApplied].Command,
				CommandIndex: rf.lastApplied,
			})
		}
		rf.mu.Unlock()

		for _, msg := range msgs {
			rf.applyCh <- msg
		}

		rf.mu.Lock()
	}

	rf.mu.Unlock()


}


func (rf *Raft) start_election() {
	rf.mu.Lock()
	rf.role = Candidate
	rf.currentTerm += 1
	rf.votedFor = rf.me
	rf.lastHeartbeatTime = time.Now()
	rf.electionTimeout = time.Duration(150 + rand.Intn(150)) * time.Millisecond
	electionTerm := rf.currentTerm
	LastLogIndex := len(rf.logs) - 1
	LastLogTerm := rf.logs[len(rf.logs)-1].Term
	voteCount := 1

	for indx, _ := range rf.peers {
		if rf.role != Candidate {
			break
		}
		if indx == rf.me {
			continue
		}
		if rf.currentTerm != electionTerm {
			rf.role = Follower
			break
		}
		rf.mu.Unlock()

		go func (server int){
			Args := RequestVoteArgs{}
			Reply := RequestVoteReply{}
			Args.CandiateTerm = electionTerm
			Args.CandidateId = rf.me
			Args.LastLogIndex = LastLogIndex
			Args.LastLogTerm = LastLogTerm
			ok := rf.sendRequestVote(server, &Args, &Reply)
			rf.mu.Lock()
			if ok {
				if rf.currentTerm < Reply.Term {
					rf.role = Follower
					rf.currentTerm = Reply.Term
					rf.votedFor = -1
				}
				if Reply.Voted == true {
					voteCount ++
				}
	
				if rf.role == Candidate && rf.currentTerm == electionTerm && voteCount > len(rf.peers)/2 {
					rf.role = Leader
					rf.mu.Unlock()
					rf.reinitializeIndex()
					rf.mu.Lock()
					for server, _ := range rf.peers {
						if rf.role != Leader {
							break
						}
						if server == rf.me {
							continue
						}

						rf.mu.Unlock()
						go rf.sendHeartBeat(server)
						rf.mu.Lock()

					}
				}

			}else 
			{
				//fmt.Println("Network error or server is dead.")
			}
			rf.mu.Unlock()
	
		}(indx)

		rf.mu.Lock()

	}
	rf.mu.Unlock()
}


func (rf *Raft)ticker() {
	rf.mu.Lock()
	for rf.killed() == false {
		role := rf.role
		rf.mu.Unlock()

		if role == Leader {
			time.Sleep(100*time.Millisecond)	// Don't know about the logic of keeping those times

			rf.mu.Lock()
			for server, _ := range rf.peers {
				if rf.role != Leader {
					break
				}
				if server == rf.me {continue}
				rf.mu.Unlock()
				go rf.sendHeartBeat(server)
				rf.mu.Lock()
			}
		}else {
			time.Sleep(10*time.Millisecond)

			rf.mu.Lock()
			if time.Since(rf.lastHeartbeatTime) >= rf.electionTimeout {

				rf.mu.Unlock()
				go rf.start_election()
				rf.mu.Lock()
			}
		}

	}
	rf.mu.Unlock()
}

func Make(peers []*labrpc.ClientEnd, me int,
	persister *Persister, applyCh chan ApplyMsg) *Raft {
	rf := &Raft{}

	rf.mu.Lock()
	
	rf.peers = peers
	rf.persister = persister
	rf.me = me
	rf.role = Follower
	rf.currentTerm = 1
	rf.votedFor = -1
	rf.dead = 0
	rf.lastHeartbeatTime = time.Now()
	rf.electionTimeout = time.Duration(150 + rand.Intn(150)) * time.Millisecond
	rf.logs = make([]logEntry, 1)
	rf.commitIndex = 0
	rf.lastApplied = 0
	rf.applyCh = applyCh
	rf.nextIndex = make([]int, len(rf.peers))
	rf.matchIndex = make([]int, len(rf.peers))	//matchIndex initialization
	for indx, _ := range rf.nextIndex {
		rf.nextIndex[indx] = 1
	}
	rf.mu.Unlock()
	// Your initialization code here (2A, 2B, 2C).
	go rf.ticker() 
	go rf.sendToStateMachine()
	// initialize from state persisted before a crash
	rf.readPersist(persister.ReadRaftState())


	return rf
}
