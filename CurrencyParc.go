package main

import (
	"fmt"
	"time"
	"math/rand"
	"sync"
)



type Order struct{
	ID int
	Status string
	mu sync.Mutex
}

// var (
// 	totalUpdates int
// 	updateMutex sync.Mutex
// )


func main () {
// Opitions that dont make sense
	// Scan Line - rquries key to termienate
	
	var wg sync.WaitGroup
	wg.Add(3) // add 3 to total counter to decmrent

	//channles reieiveve data from one go routine and reieiceve in antoher
	// buffered channels sycnrhrnous channels that blocks till the reciver is ready to reicieve

	orderChan :=  make(chan *Order, 20)
	processChan := make(chan *Order ,20)

	go func(){
		defer wg.Done()
		for _,orders := range generateOrder(20){
			orderChan <- orders //blockign operiation till there is a reiceiive

		}
		close(orderChan) //closes channel after genreation to prevent deadlock as only 20 orders are gnereated

	
		fmt.Println("Done with generating Orders")
	}()

	
	// orders := generateOrder(20)
	
	
	go processOrders(orderChan, processChan, &wg)

	go func(){
		defer wg.Done()

		for{
			select{
			case processOrder, ok := <- processChan:
				if !ok {
					fmt.Println(
						"Processing channel Closed",
					)
					return
				}
				fmt.Printf(
					"Processed Order %d with status : %s \n", 
					processOrder.ID,
					processOrder.Status, 
				)
			case <- time.After(10 * time.Second):
				fmt.Println(
					"Time outed waiting for op",
				)
				return
			}
		}
	}()
	
		
	// go func(){
	// 	defer wg.Done()
	//  processOrders(orders)

	// }()

	// for i:= 0; i < 3 ; i++{
	// 	go func(){
	// 		defer wg.Done()
	// 		for _,order := range orders {
	// 			updateOrderStatuses(order)
	// 		}
	// 	}()
	// }
	
	wg.Wait()


	// reportOrderStatus(orders)
	// fmt.Println(totalUpdates)	
	

	// fmt.Println(orders)

	// for _, order := range orders{
	// 	fmt.Printf("ID : %d, Status : %s\n", order.ID, order.Status)
	// }
	fmt.Println("Operations Completed")

}




func generateOrder (count int) []*Order{
	orders := make([]*Order, count)

	for i:= 0 ; i < count ;i++{
		orders[i] = &Order{
			ID: i + 1, 
			Status : "Pending",
		}
	}
	return orders
}

func processOrders(
	inChan <- chan *Order, // only reiceiveing chan <- Order would be only rsenidng
	 outChan chan <- *Order,
	wg *sync.WaitGroup,){

	defer func() {	
		wg.Done()
		close(outChan)
	}()
	
	for order := range inChan{ // loops unitl channel is closed
		time.Sleep(time.Duration(rand.Intn(500)) * 
		time.Millisecond,
		)
		order.Status = "Processed"
		outChan <- order

	// fmt.Printf("Process Orders Completed : %d \n", order.ID)
	}
		// for _, order := range orders{
			
		// }
}


// func updateOrderStatuses(order * Order ){
// 		order.mu.Lock()
// 		time.Sleep(
// 			time.Duration(rand.Intn(500)) * 
// 			time.Millisecond,
// 		)
// 		status := []string{
// 			"Processing", "Shipped", "Delivered",
// 		}[rand.Intn(3)]

// 		order.Status = status
// 		fmt.Printf(
// 			"Updated order %d , Status : %s\n",
// 			order.ID, status,
// 		)
// 		order.mu.Unlock()

// 		updateMutex.Lock()
// 		defer updateMutex.Unlock()
// 		currentUpdates := totalUpdates
// 		time.Sleep(5 * time.Millisecond)
// 		totalUpdates = currentUpdates +1
// }


// func reportOrderStatus(orders []*Order){

// 		time.Sleep(1 * time.Second)
// 		fmt.Println("\n ---Order Status Report --- ")

// 		for _, order := range orders{
// 			fmt.Printf(
// 				"Order %d: %s\n",
// 				order.ID, order.Status,

// 			)
// 		}
// 		fmt.Println("----\n")
// }