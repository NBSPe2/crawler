package main

import (
	"crawler/config"
	"crawler/dongchedi"
	eng "crawler/engine"
	"fmt"
)

type engine interface {
	Run(seeds ...eng.Request)
}

func main() {
	itemChan := make(chan any)

	var e engine = &eng.ConcurrentEngine{
		WorkerCount:      4,
		ItemChan:         itemChan,
		RequestProcessor: eng.Work,
	}

	go func() {
		for {
			item := <-itemChan
			fmt.Printf("got item: %v\n", item)
		}
	}()

	e.Run(eng.Request{
		Url: "https://www.dongchedi.com",
		Parser: eng.NewFuncParser(
			dongchedi.ParseModel,
			config.PARSE_MODEL_FUNC_NAME,
		),
	})
}
