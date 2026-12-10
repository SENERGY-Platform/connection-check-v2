/*
 * Copyright (c) 2023 InfAI (CC SES)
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

package configuration

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"reflect"
	"regexp"
	"runtime/debug"
	"strconv"
	"strings"
	"time"

	struct_logger "github.com/SENERGY-Platform/go-service-base/struct-logger"
)

type Config struct {
	PrometheusPort                            string   `json:"prometheus_port"`
	Debug                                     bool     `json:"debug"`
	TopicGenerator                            string   `json:"topic_generator"`
	KafkaUrl                                  string   `json:"kafka_url"`
	DeviceRepositoryUrl                       string   `json:"device_repository_url"`
	VerneManagementUrl                        string   `json:"verne_management_url" config:"secret"`
	VerneSnapshotRefreshInterval              string   `json:"verne_snapshot_refresh_interval"`
	VerneSnapshotMaxAge                       string   `json:"verne_snapshot_max_age"`
	VerneSnapshotRowTimeout                   string   `json:"verne_snapshot_row_timeout"`
	HandledProtocols                          []string `json:"handled_protocols"`
	AuthEndpoint                              string   `json:"auth_endpoint"`
	AuthClientId                              string   `json:"auth_client_id" config:"secret"`
	AuthClientSecret                          string   `json:"auth_client_secret" config:"secret"`
	AuthExpirationTimeBuffer                  float64  `json:"auth_expiration_time_buffer"`
	DeviceTypeCacheExpiration                 string   `json:"device_type_cache_expiration"`
	HubProtocolCheckCacheExpiration           string   `json:"hub_protocol_check_cache_expiration"`
	PermissionsRequestDeviceBatchSize         int      `json:"permissions_request_device_batch_size"`
	PermissionsRequestHubBatchSize            int      `json:"permissions_request_hub_batch_size"`
	MinimalRecheckWaitDuration                string   `json:"minimal_recheck_wait_duration"`
	DeviceCheckInterval                       string   `json:"device_check_interval"`
	HubCheckInterval                          string   `json:"hub_check_interval"`
	DeviceConnectionLogTopic                  string   `json:"device_connection_log_topic"`
	HubConnectionLogTopic                     string   `json:"hub_connection_log_topic"`
	ExportTotalConnected                      bool     `json:"export_total_connected"`
	MaxErrorCountTilFatal                     int64    `json:"max_error_count_til_fatal"`
	HttpRequestTimeout                        string   `json:"http_request_timeout"`
	LastMessageDBUrl                          string   `json:"last_message_db_url"`
	UseUTC                                    bool     `json:"use_utc"`
	ServerPort                                string   `json:"server_port"`
	ApiDocsProviderBaseUrl                    string   `json:"api_docs_provider_base_url"`
	DeviceClassesWithoutExpectedSubscriptions []string `json:"device_classes_without_expected_subscriptions"`
	ChirpstackUrl                             string   `json:"chirpstack_url" config:"secret"`
	ChirpstackToken                           string   `json:"chirpstack_token" config:"secret"`

	//WaitForClusterRouting is waited before the service starts, so that cluster routing and DNS can settle;
	//a duration string like "5s". Empty or "-" starts at once.
	WaitForClusterRouting string `json:"wait_for_cluster_routing"`

	LogLevel string       `json:"log_level"`
	logger   *slog.Logger `json:"-"`
}

// loads config from json in location and used environment variables (e.g KafkaUrl --> KAFKA_URL)
func Load(location string) (config Config, err error) {
	file, err := os.Open(location)
	if err != nil {
		return config, err
	}
	err = json.NewDecoder(file).Decode(&config)
	if err != nil {
		return config, err
	}
	handleEnvironmentVars(&config)
	config.GetLogger()
	return config, nil
}

var camel = regexp.MustCompile("(^[^A-Z]*|[A-Z]*)([A-Z][^A-Z]+|$)")

func fieldNameToEnvName(s string) string {
	var a []string
	for _, sub := range camel.FindAllStringSubmatch(s, -1) {
		if sub[1] != "" {
			a = append(a, sub[1])
		}
		if sub[2] != "" {
			a = append(a, sub[2])
		}
	}
	return strings.ToUpper(strings.Join(a, "_"))
}

// preparations for docker
func handleEnvironmentVars(config *Config) {
	configValue := reflect.Indirect(reflect.ValueOf(config))
	configType := configValue.Type()
	for index := 0; index < configType.NumField(); index++ {
		fieldName := configType.Field(index).Name
		fieldConfig := configType.Field(index).Tag.Get("config")
		envName := fieldNameToEnvName(fieldName)
		envValue := os.Getenv(envName)
		if envValue != "" {
			if !strings.Contains(fieldConfig, "secret") {
				fmt.Println("use environment variable: ", envName, " = ", envValue)
			}
			if configValue.FieldByName(fieldName).Kind() == reflect.Int64 || configValue.FieldByName(fieldName).Kind() == reflect.Int {
				i, _ := strconv.ParseInt(envValue, 10, 64)
				configValue.FieldByName(fieldName).SetInt(i)
			}
			if configValue.FieldByName(fieldName).Kind() == reflect.String {
				configValue.FieldByName(fieldName).SetString(envValue)
			}
			if configValue.FieldByName(fieldName).Kind() == reflect.Bool {
				b, _ := strconv.ParseBool(envValue)
				configValue.FieldByName(fieldName).SetBool(b)
			}
			if configValue.FieldByName(fieldName).Kind() == reflect.Float64 {
				f, _ := strconv.ParseFloat(envValue, 64)
				configValue.FieldByName(fieldName).SetFloat(f)
			}
			if configValue.FieldByName(fieldName).Kind() == reflect.Slice {
				val := []string{}
				for _, element := range strings.Split(envValue, ",") {
					val = append(val, strings.TrimSpace(element))
				}
				configValue.FieldByName(fieldName).Set(reflect.ValueOf(val))
			}
			if configValue.FieldByName(fieldName).Kind() == reflect.Map {
				value := map[string]string{}
				for _, element := range strings.Split(envValue, ",") {
					keyVal := strings.Split(element, ":")
					key := strings.TrimSpace(keyVal[0])
					val := strings.TrimSpace(keyVal[1])
					value[key] = val
				}
				configValue.FieldByName(fieldName).Set(reflect.ValueOf(value))
			}
		}
	}
}

func (this *Config) GetLogger() *slog.Logger {
	if this.logger == nil {
		if this.Debug {
			this.LogLevel = "debug"
		}
		info, ok := debug.ReadBuildInfo()
		project := ""
		org := ""
		if ok {
			if parts := strings.Split(info.Main.Path, "/"); len(parts) > 2 {
				project = strings.Join(parts[2:], "/")
				org = strings.Join(parts[:2], "/")
			}
		}
		this.logger = struct_logger.New(
			struct_logger.Config{
				Handler:    struct_logger.JsonHandlerSelector,
				Level:      this.LogLevel,
				TimeFormat: time.RFC3339Nano,
				TimeUtc:    true,
				AddMeta:    true,
			},
			os.Stdout,
			org,
			project,
		)
		slog.SetDefault(this.logger)
		slog.SetLogLoggerLevel(slog.LevelInfo)
	}
	return this.logger
}
