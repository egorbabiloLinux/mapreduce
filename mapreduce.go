package main 

import (
	"bufio"	
	"fmt"	
	"log"	
	"os"	
	"sync"	
)

type Task struct {
	filename string
}

func main(r) {
	filename := "input.txt"

	numMappers := 3
	numReducers := 2

	mapTask := make(chan Task, numMappers)
	intermediateData := make(chan map[string]int, numMappers)
	reduceTasks := make(chan map[string]int, numReducers)

	var wa sync.WaitGroup

	for i := 0; i < numMappers; i++ {
		wg.Add(1)
		go mapper(mapTasks, intermediateData, &wg)
	}

	go shuffler(intermediateData, reduceTasks, numMappers)

	for i := 0; i < numReducers; i++ {
		wg.Add(1)
		go reducer(reduceTasks, &wg)
	}
}

func mapper(task <-chan Task, intermeditateData chan<- map[string]int, wg *sync.WaitGroup) {
	defer wg.Done()

	for task := range tasks {
		file, err := os.Open(task.filename)
		if err != nil {
			log.Fatalf("failed to open file: %s", err)
		}
		defer file.Close()

		scanner := bufio.NewScanner(file)
		counts := make(map[string]int)
		for scanner.Scan() {
			line := scanner.Text()
			words := strings.Fields(line)
			for _, word := range words {
				counts[word]++
			}
		}
		intermediateData <- counts
	}
}
	

func shuffler(intermediateData <-chan map[string]int, reduceTasks chan<- map[string]int, numMappers int) {
	aggregateData := make(map[string]int)

	for data := range intermediatteData {
		for key, value := range data {
			aggregatedData[key] += value 
		}
	}

	reduceTasks <- aggregatedData
} 
