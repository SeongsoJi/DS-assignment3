package main

import (
	"container/list"
	"fmt"
	"mapreduce"
	"os"
	"strconv"
	"strings"
	"unicode" // [추가] 특수문자인지 판별하는 도구
)

// Map 함수: 문자가 아닌 것(특수문자, 공백 등)을 기준으로 단어를 쪼갬
func Map(value string) *list.List {
	res := list.New()

	// 1. 단어를 쪼개는 기준 함수 정의 (문자가 아니면 쪼갠다)
	f := func(c rune) bool {
		return !unicode.IsLetter(c)
	}

	// 2. 위 기준(f)을 적용해서 단어만 쏙쏙 뽑아냄.
	words := strings.FieldsFunc(value, f)

	// 3. 뽑아낸 단어들을 리스트에 담음.
	for _, w := range words {
		kv := mapreduce.KeyValue{Key: w, Value: "1"}
		res.PushBack(kv)
	}

	return res
}

// Reduce 함수
func Reduce(key string, values *list.List) string {
	sum := 0
	for e := values.Front(); e != nil; e = e.Next() {
		v := e.Value.(string)
		count, _ := strconv.Atoi(v)
		sum += count
	}
	return strconv.Itoa(sum)
}

// Main 함수
func main() {
	if len(os.Args) != 4 {
		fmt.Printf("%s: see usage comments in file\n", os.Args[0])
	} else if os.Args[1] == "master" {
		if os.Args[3] == "sequential" {
			mapreduce.RunSingle(5, 3, os.Args[2], Map, Reduce)
		} else {
			mr := mapreduce.MakeMapReduce(5, 3, os.Args[2], os.Args[3])
			// Wait until MR is done
			<-mr.DoneChannel
		}
	} else {
		mapreduce.RunWorker(os.Args[2], os.Args[3], Map, Reduce, 100)
	}
}
