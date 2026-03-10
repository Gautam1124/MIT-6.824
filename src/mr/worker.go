package mr

import (
	"bufio"
	"fmt"
	"hash/fnv"
	"io"
	"log"
	"net/rpc"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
)

//
// Map functions return a slice of KeyValue.
//
type KeyValue struct {
	Key   string
	Value string
}

type ByKey []KeyValue

// for sorting by key.
func (a ByKey) Len() int           { return len(a) }
func (a ByKey) Swap(i, j int)      { a[i], a[j] = a[j], a[i] }
func (a ByKey) Less(i, j int) bool { return a[i].Key < a[j].Key }

//
// use ihash(key) % NReduce to choose the reduce
// task number for each KeyValue emitted by Map.
//
func ihash(key string) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() & 0x7fffffff)
}


//
// main/mrworker.go calls this function.
//
func Worker(mapf func(string, string) []KeyValue,
	reducef func(string, []string) string) {

	// Your worker implementation here.
	for true {
		args := Args{}
		reply := Reply{}

		call("Master.AssignTask", &args, &reply)
		if reply.MapId == -1 && reply.ReduceId == -1 {
			break
		}

		if reply.MapId != -1 {
			//Do the Map work
			file, err := os.Open(reply.Filename)
			if err != nil {
				log.Fatalf("cannot open %v", reply.Filename)
			}
			content, err := io.ReadAll(file)
			if err != nil {
				log.Fatalf("cannot Read %v", reply.Filename)
			}


			keyValues := mapf(reply.Filename, string(content))
			fileDescriptor := make([]*os.File, reply.NReduce)

			for _, kv := range keyValues {
				hashvalue := ihash(kv.Key) % reply.NReduce
				if fileDescriptor[hashvalue] == nil {
					fileName := "mr-" + strconv.Itoa(reply.MapId) + "-" + strconv.Itoa(hashvalue)
					fileDescriptor[hashvalue], err  = os.Create(fileName)
					if err != nil {
						log.Fatalf("cannot create %v", fileName)
					}
				}

				fmt.Fprintf(fileDescriptor[hashvalue], "%v %v\n", kv.Key, kv.Value)
			}
			i := 0
			for i < reply.NReduce {
				if fileDescriptor[i] != nil {
					fileDescriptor[i].Close()
				}
				i++
			}

			args.Done = 1
			args.MapId = reply.MapId
			args.ReduceId = -1

			call("Master.ReportDone", args, reply)
			
		}else 
		{
			//Do the Reduce work
			reduceId := reply.ReduceId
			files, err := filepath.Glob("mr-*-" + strconv.Itoa(reduceId))
			if err != nil {
				log.Fatalf("cannot open wildcard matching")
			}
			intermediate := []KeyValue{}

			for _, file := range files {
				fd, err := os.Open(file)
				if err != nil {
					log.Fatalf("cannot open %v", file)
				}
				scanner := bufio.NewScanner(fd)
				for scanner.Scan() {
					line := scanner.Text()
					words := strings.Split(line, " ")
					intermediate = append(intermediate, KeyValue{words[0], words[1]})
				}
				fd.Close()
				os.Remove(file)
			}

			sort.Sort(ByKey(intermediate))

			oname := "mr-out-1"
			ofile, _ := os.Create(oname)
			i := 0
			for i < len(intermediate) {
				j := i + 1
				for j < len(intermediate) && intermediate[j].Key == intermediate[i].Key {
					j++
				}
				values := []string{}
				for k := i; k < j; k++ {
					values = append(values, intermediate[k].Value)
				}
				output := reducef(intermediate[i].Key, values)
			
				// this is the correct format for each line of Reduce output.
				fmt.Fprintf(ofile, "%v %v\n", intermediate[i].Key, output)
			
				i = j
			}
		
			ofile.Close()


			args.Done = 1
			args.ReduceId = reduceId
			args.MapId = -1
			fmt.Printf("Task done MasterId : %d, ReduceId: %d \n", args.MapId, args.ReduceId)
			call("Master.ReportDone", args, reply)
		}
	}
}

//
// example function to show how to make an RPC call to the master.
//
// the RPC argument and reply types are defined in rpc.go.
//
func CallExample() {

	// declare an argument structure.
	args := ExampleArgs{}

	// fill in the argument(s).
	args.X = 99

	// declare a reply structure.
	reply := ExampleReply{}

	// send the RPC request, wait for the reply.
	call("Master.Example", &args, &reply)
	// call("")

	// reply.Y should be 100.
	fmt.Printf("reply.Y %v\n", reply.Y)
}

//
// send an RPC request to the master, wait for the response.
// usually returns true.
// returns false if something goes wrong.
//
func call(rpcname string, args interface{}, reply interface{}) bool {
	// c, err := rpc.DialHTTP("tcp", "127.0.0.1"+":1234")
	sockname := masterSock()
	c, err := rpc.DialHTTP("unix", sockname)
	if err != nil {
		log.Fatal("dialing:", err)
	}
	defer c.Close()

	err = c.Call(rpcname, args, reply)
	if err == nil {
		return true
	}

	fmt.Println(err)
	return false
}
