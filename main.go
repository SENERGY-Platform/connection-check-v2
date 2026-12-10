/*
 * Copyright 2023 InfAI (CC SES)
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package main

import (
	"context"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/SENERGY-Platform/api-docs-provider/lib/client"
	"github.com/SENERGY-Platform/connection-check-v2/docs"
	"github.com/SENERGY-Platform/connection-check-v2/pkg"
	"github.com/SENERGY-Platform/connection-check-v2/pkg/configuration"
)

func main() {
	configLocation := flag.String("config", "config.json", "configuration file")
	flag.Parse()

	config, err := configuration.Load(*configLocation)
	if err != nil {
		log.Fatal(err)
	}

	if config.WaitForClusterRouting != "" && config.WaitForClusterRouting != "-" {
		delay, err := time.ParseDuration(config.WaitForClusterRouting)
		if err != nil {
			log.Fatal("ERROR: invalid wait_for_cluster_routing ", err)
		}
		config.GetLogger().Info("wait for cluster routing", "delay", delay.String())
		time.Sleep(delay)
	}

	ctx, cancel := context.WithCancel(context.Background())
	wg := &sync.WaitGroup{}

	err = pkg.Start(ctx, wg, config)
	if err != nil {
		log.Fatal(err)
	}

	if config.ApiDocsProviderBaseUrl != "" && config.ApiDocsProviderBaseUrl != "-" {
		err = PublishAsyncApiDoc(config)
		if err != nil {
			config.GetLogger().Error("unable to publish async api docs", "error", err.Error())
		}
	}

	go func() {
		shutdown := make(chan os.Signal, 1)
		signal.Notify(shutdown, syscall.SIGINT, syscall.SIGTERM, syscall.SIGKILL)
		sig := <-shutdown
		config.GetLogger().Info("received shutdown signal", "signal", sig)
		cancel()
	}()

	<-ctx.Done() //waiting for context end; may happen by shutdown signal
	wg.Wait()    //give go routines time for cleanup and last messages
}

func PublishAsyncApiDoc(conf configuration.Config) error {
	ctx, _ := context.WithTimeout(context.Background(), 30*time.Second)
	return client.New(http.DefaultClient, conf.ApiDocsProviderBaseUrl).AsyncapiPutDoc(ctx, "github_com_SENERGY-Platform_connection-check-v2", docs.AsyncApiDoc)
}
