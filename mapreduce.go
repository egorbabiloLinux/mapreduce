package main 

import (
	"bufio"	
	"fmt"	
	"log"	
	"os"	
	"sync"	
	"strings"
)

type Task struct {
	line string
}

func main() {
	filename := "input.txt"

	numMappers := 3
	numReducers := 2

	mapTasks := make(chan Task, numMappers)
	intermediateData := make(chan map[string]int, numMappers)

	var wgMappers sync.WaitGroup
	var wgReducers sync.WaitGroup

	for i := 0; i < numMappers; i++ {
		wgMappers.Add(1)
		go mapper(mapTasks, intermediateData, &wgMappers)
	}

	go func() {
		wgMappers.Wait()
		close(intermediateData)
	}()

	reduceChans := make([]chan map[string]int, numReducers)
	for i := 0; i < numReducers; i++ {
		reduceChans[i] = make(chan map[string]int, 10)
	}

	go shuffler(intermediateData, reduceChans)

	for i := 0; i < numReducers; i++ {
		wgReducers.Add(1)
		go reducer(reduceChans[i], &wgReducers)
	}

	file, err := os.Open(filename)
	if err != nil {
		log.Fatalf("failed to open file: %s", err)
	} 

	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		mapTasks <- Task{line: scanner.Text()}
	}
	close(mapTasks)

	wgReducers.Wait()

	fmt.Println("mapreduce ended")
}

func mapper(tasks <-chan Task, intermediateData chan<- map[string]int, wg *sync.WaitGroup) {
	defer wg.Done()

	for task := range tasks {
		counts := make(map[string]int)
		words := strings.Fields(task.line)
		
		for _, word := range words {
			counts[word]++
		}
	
		intermediateData <- counts
	}
}
	

func shuffler(intermediateData <-chan map[string]int, reduceChans []chan map[string]int) {
	for data := range intermediateData {
		partitioned := make([]map[string]int, len(reduceChans))
		for i := range partitioned {
			partitioned[i] = make(map[string]int)
		}

		for key, value := range data {
			idx := hash(key) % len(reduceChans)
			partitioned[idx][key] += value 
		}

		for i, ch := range reduceChans {
			if len(partitioned[i]) > 0 {
				ch <- partitioned[i]
			}
		}
	}

	for _, ch := range reduceChans {
		close(ch)
	}
}

func reducer(reduceTasks <-chan map[string]int, wg *sync.WaitGroup) {
	defer wg.Done()
	finalCounts := make(map[string]int)

	for task := range reduceTasks {
		for word, count := range task {
			finalCounts[word] += count 
		}	
	}

	for word, count := range finalCounts {
		fmt.Printf("%s: %d\n", word, count)
	}
}

func hash(s string) int {
	h := 0
	for _, c := range s {
		h = h*31 + int(c)
	}
	if h < 0 {
		h = -h 
	}	
	return h
}
