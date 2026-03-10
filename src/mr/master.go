package mr

import (
	"log"
	"net"
	"net/http"
	"net/rpc"
	"os"
	"sync"
	"time"
)



type TaskState int

const (
	Idle TaskState = iota
	Running
	Done
)
type Master struct {
	// Your definitions here.\
	// Data structure to keep the 
	fileNames []string
	nReduce int

	mapTasks []TaskState
	reduceTasks []TaskState

	mapTasksStart []time.Time
	reduceTasksStart []time.Time

	mtx sync.Mutex
}


// Your code here -- RPC handlers for the worker to call.

//
// an example RPC handler.
//
// the RPC argument and reply types are defined in rpc.go.
//
func (m *Master) Example(args *ExampleArgs, reply *ExampleReply) error {
	reply.Y = args.X + 1
	return nil
}

func (m *Master) AssignTask(args *Args, reply *Reply) error {
	//Check for any Mapping Task
	reply.ReduceId , reply.MapId = -1, -1
	reply.NReduce = m.nReduce

	m.mtx.Lock()
	for i := 0; i < len(m.fileNames); i++ {
		if m.mapTasks[i] == Idle || (m.mapTasks[i] == Running && (time.Since(m.mapTasksStart[i]) > (10 * time.Second))) {
			reply.Filename = m.fileNames[i];
			reply.MapId = i
			m.mapTasks[i] = Running
			m.mapTasksStart[i] = time.Now()
			m.mtx.Unlock()
			return nil
		}
	}
	m.mtx.Unlock()

	// Add a way so that it doesn't proceed, until all are done and none of them are in Running.

	for i := 0; i < len(m.fileNames); i++ {
		for m.mapTasks[i] == Running {
			time.Sleep(time.Second)
		}
	}

	m.mtx.Lock()
	for i := 0; i < m.nReduce; i++ {
		if m.reduceTasks[i] == Idle || (m.reduceTasks[i] == Running && (time.Since(m.reduceTasksStart[i]) > 10 * time.Second)) {
			reply.ReduceId = i
			m.reduceTasks[i] = Running
			m.reduceTasksStart[i] = time.Now()
			m.mtx.Unlock()
			return nil
		}
	}
	m.mtx.Unlock()


	return nil
}

func (m *Master) ReportDone(args *Args, reply *Reply) error {
	if args.Done == 1 {
		m.mtx.Lock()
		if args.ReduceId == -1 {
			m.mapTasks[args.MapId] = Done
		} else 
		{
			m.reduceTasks[args.ReduceId] = Done
		}
		m.mtx.Unlock()
	}
	return nil
}

//
// start a thread that listens for RPCs from worker.go
//
func (m *Master) server() {
	rpc.Register(m)
	rpc.HandleHTTP()
	//l, e := net.Listen("tcp", ":1234")
	sockname := masterSock()
	os.Remove(sockname)
	l, e := net.Listen("unix", sockname)
	if e != nil {
		log.Fatal("listen error:", e)
	}
	go http.Serve(l, nil)
}

//
// main/mrmaster.go calls Done() periodically to find out
// if the entire job has finished.
//
func (m *Master) Done() bool {
	ret := false

	// Your code here.
	n := len(m.reduceTasks)
	// mtx is not needed because it is not changing the state and the Done() is called repeatly.
	i := 0
	for i < n {
		if m.reduceTasks[i] != Done {
			ret = true
			break
		}
		i++
	}
	
	return !ret
}

//
// create a Master.
// main/mrmaster.go calls this function.
// nReduce is the number of reduce tasks to use.
//
func MakeMaster(files []string, nReduce int) *Master {
	m := Master{}

	m.fileNames = files
	n := len(files)

	m.nReduce = nReduce

	m.mapTasks = make([]TaskState, n)
	m.reduceTasks = make([]TaskState, nReduce)

	m.mapTasksStart = make([]time.Time, n)
	m.reduceTasksStart = make([]time.Time, nReduce)

	m.server()
	return &m
}
