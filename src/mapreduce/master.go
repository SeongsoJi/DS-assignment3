package mapreduce

import (
	"container/list"
	"fmt"
	"sync"
)

// [중요] 기다리기(Wait) 기능을 위해 새로 추가된 도구

type WorkerInfo struct {
	address string
	// You can add definitions here.
}

// Clean up all workers by sending a Shutdown RPC to each one of them Collect
// the number of jobs each work has performed.
func (mr *MapReduce) KillWorkers() *list.List {
	l := list.New()
	for _, w := range mr.Workers {
		DPrintf("DoWork: shutdown %s\n", w.address)
		args := &ShutdownArgs{}
		var reply ShutdownReply
		ok := call(w.address, "Worker.Shutdown", args, &reply)
		if ok == false {
			fmt.Printf("DoWork: RPC %s shutdown error\n", w.address)
		} else {
			l.PushBack(reply.Njobs)
		}
	}
	return l
}

func (mr *MapReduce) RunMaster() *list.List {
	// 1. 일꾼들을 관리할 대기실(Channel)을 만듭니다.
	workerChannel := make(chan string, 10)

	// 2. [백그라운드] 새로운 일꾼이 등록되면 대기실로 보냅니다.
	// (mr.registerChannel은 시스템이 자동으로 일꾼을 넣어주는 곳입니다)
	go func() {
		for worker := range mr.registerChannel {
			workerChannel <- worker
		}
	}()

	// 3. 작업을 처리하는 공통 함수 (Map 또는 Reduce)
	runStage := func(jobType JobType, nJobs int, nOther int) {
		var wg sync.WaitGroup // 모든 작업이 끝날 때까지 기다리는 도구
		wg.Add(nJobs)         // "해야 할 일이 nJobs개 있다"고 등록

		for i := 0; i < nJobs; i++ {
			// 병렬 처리를 위해 go 루틴 사용 (일꾼들에게 동시에 지시)
			go func(jobId int) {
				for { // [Part 3 대비] 성공할 때까지 무한 재시도 (고장 처리 로직)
					// 대기실에서 노는 일꾼을 한 명 데려옵니다. (없으면 기다림)
					worker := <-workerChannel

					// 작업 지시서 작성
					args := &DoJobArgs{mr.file, jobType, jobId, nOther}
					var reply DoJobReply

					// 전화 걸어서 일 시키기 (RPC)
					ok := call(worker, "Worker.DoJob", args, &reply)

					if ok {
						// 성공했으면 완료 도장 찍기
						wg.Done()
						// 일꾼을 다시 대기실로 돌려보냄 (재활용)
						workerChannel <- worker
						return // 루프 종료
					}
					// 실패(ok == false)하면?
					// 루프가 다시 돌면서 다른 일꾼을 기다립니다. (이게 바로 Fault Tolerance!)
				}
			}(i)
		}
		wg.Wait() // 모든 작업(nJobs)이 다 끝날 때까지 여기서 멈춰서 기다림
	}

	// 4. Map 단계 실행 (Map 작업 다 끝날 때까지 기다림)
	fmt.Printf("Starting Map Phase...\n")
	runStage(Map, mr.nMap, mr.nReduce)

	// 5. Reduce 단계 실행 (Reduce 작업 다 끝날 때까지 기다림)
	fmt.Printf("Starting Reduce Phase...\n")
	runStage(Reduce, mr.nReduce, mr.nMap)

	// 6. 모든 작업 완료 후 일꾼 퇴근시키기
	return mr.KillWorkers()
}
