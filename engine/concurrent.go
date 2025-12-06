package engine

type ConcurrentEngine struct {
	WorkerCount      int
	ItemChan         chan any
	RequestProcessor Processor
}

type Processor func(*Request) *Result

func (c *ConcurrentEngine) Run(seeds ...Request) {
	requestChan := make(chan *Request)
	resultChan := make(chan *Result)

	for i := 0; i < c.WorkerCount; i++ {
		c.createWorker(i, requestChan, resultChan)
	}

	for _, seed := range seeds {
		requestChan <- &seed
	}

	for {
		out := <-resultChan

		for _, item := range out.Items {
			go func() {
				c.ItemChan <- item
			}()
		}

		for _, request := range out.Requests {
			go func() {
				requestChan <- &request
			}()
		}
	}
}

func (c *ConcurrentEngine) createWorker(_ int, requestChan chan *Request, resultChan chan *Result) {
	// a worker is a go func
	go func() {
		for {
			// it is very clear
			// get request from request channel
			// process get result by request
			// pass result to result channel
			request := <-requestChan
			result := c.RequestProcessor(request)
			resultChan <- result
		}
	}()
}
