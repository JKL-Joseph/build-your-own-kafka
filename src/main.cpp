#include <algorithm>
#include <array>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <netdb.h>
#include <string>
#include <unistd.h>
#include <arpa/inet.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <vector>
#include "../include/data.h"
#include "../include/metadata_manager.h"
#include <filesystem>
#include <fstream>
#include "../include/produce_api.h"
#include <thread>
void handle_client(int client_fd);

int main(int argc, char* argv[]) {
    // Disable output buffering
    std::cout << std::unitbuf;
    std::cerr << std::unitbuf;
    for (int i = 0; i < argc; i++) {
        std::cout << "Arg " << i << ": ";
        std::cout << argv[i] << std::endl;
    }
    auto& config = ConfigFile::get_instance();
    if (argc > 1) {
        config.fill_config_path(argv[1]);
        config.fill_log_root_path();
        config.print_config();
        config.collect_log_files();
        config.print_log_file();
        
    }
    std::string cluster_metadata_log_path = "/tmp/kraft-combined-logs/__cluster_metadata-0/00000000000000000000.log";
    std::string cluster_metadata_partition_path = "/tmp/kraft-combined-logs/__cluster_metadata-0/partition.metadata";
    Decoder decoder(read_file(cluster_metadata_log_path));
    config.read_topic_partition(cluster_metadata_partition_path);
    std::vector<RecordBatchI> record_batch_list;
    int cnt = 0;
    while (decoder.pos() < decoder.size()) {
        // std::cout << "pos: " << decoder.pos() << "buf_size: " << decoder.size() << std::endl;
        RecordBatchI record_batch;
        record_batch.decode(decoder, LogType::METADATA);
        
        // printf(">>>>>>>>>>>> RecordBatchI[%d] >>>>>>>>>>>>\n", cnt);
        // record_batch.print_record_batch();
        // printf("<<<<<<<<<<<< RecordBatchI[%d] <<<<<<<<<<<<\n", cnt++);
        record_batch_list.push_back(std::move(record_batch)); 
    }
    
    auto& metadata_manager = MetadataManager::get_instance();
    metadata_manager.fill(record_batch_list);
    metadata_manager.set_log_dir(config.get_log_root_path());
    LOG_LOCATION << "log-dir: " << metadata_manager.get_log_dir() << std::endl;
    // metadata_manager.print();
    // std::string log_dirs = "/tmp/kraft-combined-logs";

    int server_fd = socket(AF_INET, SOCK_STREAM, 0);
    if (server_fd < 0) {
        std::cerr << "Failed to create server socket: " << std::endl;
        return 1;
    }

    // Since the tester restarts your program quite often, setting SO_REUSEADDR
    // ensures that we don't run into 'Address already in use' errors
    int reuse = 1;
    if (setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse)) < 0) {
        close(server_fd);
        std::cerr << "setsockopt failed: " << std::endl;
        return 1;
    }

    struct sockaddr_in server_addr{};
    server_addr.sin_family = AF_INET;
    server_addr.sin_addr.s_addr = INADDR_ANY;
    server_addr.sin_port = htons(9092);

    if (bind(server_fd, reinterpret_cast<struct sockaddr*>(&server_addr), sizeof(server_addr)) != 0) {
        close(server_fd);
        std::cerr << "Failed to bind to port 9092" << std::endl;
        return 1;
    }

    int connection_backlog = 5;
    if (listen(server_fd, connection_backlog) != 0) {
        close(server_fd);
        std::cerr << "listen failed" << std::endl;
        return 1;
    }

    std::cout << "Waiting for a client to connect...\n";

    struct sockaddr_in client_addr{};
    socklen_t client_addr_len = sizeof(client_addr);

    // You can use print statements as follows for debugging, they'll be visible when running tests.
    std::cerr << "Logs from your program will appear here!\n";
    
    // TODO: Uncomment the code below to pass the first stage
    //
    while (true) {
        int client_fd = accept(server_fd, reinterpret_cast<struct sockaddr*>(&client_addr), &client_addr_len);
        std::cout << "Client connected\n";
        std::thread client_thread(handle_client, client_fd);
        client_thread.detach();
        // while (true) {
        //     LOG_LOCATION << ">>>>>>>>>>" << "CLIENT_FD: " << client_fd << ">>>>>>>>>>" << std::endl;
        //     // receive the request
        //     // | Message_size | Header | Body |
        //     std::array<uint8_t, 4> message_size_received;
        //     // header (V2)
        //     std::array<uint8_t, 2> request_api_key_received;
        //     std::array<uint8_t, 2> request_api_api_version_received;
        //     std::array<uint8_t, 4> correlation_id_received;
        //     std::array<uint8_t, 2> client_id_len_reccvived;
        //     std::vector<uint8_t> client_id;
        //     std::array<uint8_t, 1> header_tag_buffer;
            
        //     recv_all(client_fd, message_size_received.data(), message_size_received.size());
        //     int32_t message_size_parsed = read_big_endian<int32_t>(message_size_received.data());
        //     LOG_LOCATION << "message_parsed_size: " << message_size_parsed << std::endl;
        //     recv_all(client_fd, request_api_key_received.data(), request_api_key_received.size());
        //     message_size_parsed -= request_api_key_received.size();
        //     recv_all(client_fd, request_api_api_version_received.data(), request_api_api_version_received.size());
        //     message_size_parsed -= request_api_api_version_received.size();
        //     recv_all(client_fd, correlation_id_received.data(), correlation_id_received.size());
        //     message_size_parsed -= correlation_id_received.size();
        //     recv_all(client_fd, client_id_len_reccvived.data(), client_id_len_reccvived.size());
        //     message_size_parsed -= client_id_len_reccvived.size();
        //     int16_t client_id_length = (static_cast<uint16_t>(client_id_len_reccvived[0]) << 8) | static_cast<uint16_t>(client_id_len_reccvived[1]);
        //     int16_t request_version = (static_cast<uint16_t>(request_api_api_version_received[0]) << 8) | static_cast<uint16_t>(request_api_api_version_received[1]);
        //     std::cout << "received api version: " << request_version << std::endl;
        //     if (client_id_length > 0) {
        //         client_id.resize(client_id_length);
        //         recv_all(client_fd, client_id.data(), client_id.size());
        //         message_size_parsed -= client_id.size();
        //         std::cout << "client_id: " << std::string(client_id.begin(), client_id.end()) << std::endl;
        //     }
        //     recv_all(client_fd, header_tag_buffer.data(), header_tag_buffer.size());
        //     message_size_parsed -= header_tag_buffer.size();
        //     int16_t api_key = (((uint16_t)request_api_key_received[0]) << 8 | (uint16_t)request_api_key_received[1]);
        //     std::cout << "api_key: " << api_key << std::endl;

        //     std::vector<uint8_t> response;
        //     std::vector<uint8_t> response_body;    
        //     if (api_key == 75) { // "DescribeTopicPartitions" request
        //         auto parse_descri_topic_req = parse_describe_topic_partitions_req(client_fd);
        //         std::vector<std::string> topic_names = parse_descri_topic_req.topic_names;
        //         std::sort(topic_names.begin(), topic_names.end());
        //         response_body = build_describe_topic_partitions_body(topic_names, metadata_manager);
        //     } else if (api_key == 18) { // "ApiVersions" request
        //         int16_t req_api_version = static_cast<int16_t>(request_api_api_version_received[0]) << 8
        //                                 | static_cast<int16_t>(request_api_api_version_received[1]);
        //         int16_t error_code = 0;
        //         if (req_api_version > 4 || req_api_version < 0) { 
        //             error_code = 35;
        //         }
        //         LOG_LOCATION << "debug-1" << std::endl;
        //         response_body = build_api_version_res_body(error_code);
        //         LOG_LOCATION << "ApiVersions remaining: " << message_size_parsed << std::endl;
        //         if (message_size_parsed > 0) {
        //             LOG_LOCATION << "REMAINING message_size: " << message_size_parsed << std::endl;
        //             std::vector<uint8_t> buff(message_size_parsed);
        //             recv_all(client_fd, buff.data(), buff.size());
        //             LOG_LOCATION << "REMAINING message_size: " << message_size_parsed - buff.size() << std::endl;
        //         }
        //     } else if (api_key == 1) {
        //         FetchRequest fetch_request;
        //         fetch_request.parse(client_fd);
        //         fetch_request.print();
        //         if (fetch_request.get_topics_size() > 0) {
        //             std::vector<std::string> topic_name = fetch_request.get_topic_name_by_uuid(metadata_manager);
        //             for (size_t i = 0; i < topic_name.size(); i++) {
        //                 std::string path1 = config.get_log_partition_metadata_path(topic_name[i]);
        //                 config.read_topic_partition(path1);

        //                 std::string path2 = config.get_log_partition_path(topic_name[i]);
        //                 // config.read_topic_partition(path2);
        //                 fetch_request.fill_recordbatch_from_partition_log(path2);
        //             }
        //         }
        //         response_body = fetch_request.build_fetch_response_body(metadata_manager);
        //     } else if (api_key == 0) { // Produce API
        //         LOG_LOCATION << "Received Produce API request" << std::endl;
        //         Produce::ProduceApi produce_api;
                
        //         produce_api.parse_produce_request(client_fd, message_size_parsed);
        //         LOG_LOCATION << "Parse_produce_request DONE" << std::endl;

        //         produce_api.write_record_batches();
        //         LOG_LOCATION << "Write_record_batches DONE" << std::endl;
                
        //         response_body = produce_api.build_produce_response_body();
        //         LOG_LOCATION << "Build_produce_response_body DONE" << std::endl;
        //     }

        //     // build the response
        //     // 1 message_size
        //     // 2 header
        //     // 3 body
        //     int32_t message_size;
        //     message_size = response_body.size() + ((api_key == 75 || api_key == 1 || api_key == 0) ? 5 : 4);
        //     LOG_LOCATION << "message size: "<< message_size << std::endl;
        //     append_big_endian<int32_t>(response, message_size);
        //     response.insert(response.end(), correlation_id_received.begin(), correlation_id_received.end());
        //     if (api_key == 75 || api_key == 1 || api_key == 0) response.push_back((uint8_t)(0x00));
        //     response.insert(response.end(), response_body.begin(), response_body.end());

            
        //     send_all(client_fd, response.data(), response.size());
        //     LOG_LOCATION << "<<<<<<<<<<" << "CLIENT_FD: " << client_fd << "<<<<<<<<<<" << std::endl << std::endl;
        // }

        // close(client_fd);
    }
    close(server_fd);
    return 0;
}

void handle_client(int client_fd) {
    auto& metadata_manager = MetadataManager::get_instance();
    auto& config = ConfigFile::get_instance();
    while (true) {
        LOG_LOCATION << ">>>>>>>>>>" << "CLIENT_FD: " << client_fd << ">>>>>>>>>>" << std::endl;
        // receive the request
        // | Message_size | Header | Body |
        std::array<uint8_t, 4> message_size_received;
        // header (V2)
        std::array<uint8_t, 2> request_api_key_received;
        std::array<uint8_t, 2> request_api_api_version_received;
        std::array<uint8_t, 4> correlation_id_received;
        std::array<uint8_t, 2> client_id_len_reccvived;
        std::vector<uint8_t> client_id;
        std::array<uint8_t, 1> header_tag_buffer;
        
        recv_all(client_fd, message_size_received.data(), message_size_received.size());
        int32_t message_size_parsed = read_big_endian<int32_t>(message_size_received.data());
        LOG_LOCATION << "message_parsed_size: " << message_size_parsed << std::endl;
        recv_all(client_fd, request_api_key_received.data(), request_api_key_received.size());
        message_size_parsed -= request_api_key_received.size();
        recv_all(client_fd, request_api_api_version_received.data(), request_api_api_version_received.size());
        message_size_parsed -= request_api_api_version_received.size();
        recv_all(client_fd, correlation_id_received.data(), correlation_id_received.size());
        message_size_parsed -= correlation_id_received.size();
        recv_all(client_fd, client_id_len_reccvived.data(), client_id_len_reccvived.size());
        message_size_parsed -= client_id_len_reccvived.size();
        int16_t client_id_length = (static_cast<uint16_t>(client_id_len_reccvived[0]) << 8) | static_cast<uint16_t>(client_id_len_reccvived[1]);
        int16_t request_version = (static_cast<uint16_t>(request_api_api_version_received[0]) << 8) | static_cast<uint16_t>(request_api_api_version_received[1]);
        std::cout << "received api version: " << request_version << std::endl;
        if (client_id_length > 0) {
            client_id.resize(client_id_length);
            recv_all(client_fd, client_id.data(), client_id.size());
            message_size_parsed -= client_id.size();
            std::cout << "client_id: " << std::string(client_id.begin(), client_id.end()) << std::endl;
        }
        recv_all(client_fd, header_tag_buffer.data(), header_tag_buffer.size());
        message_size_parsed -= header_tag_buffer.size();
        int16_t api_key = (((uint16_t)request_api_key_received[0]) << 8 | (uint16_t)request_api_key_received[1]);
        std::cout << "api_key: " << api_key << std::endl;
        std::vector<uint8_t> response;
        std::vector<uint8_t> response_body;    
        if (api_key == 75) { // "DescribeTopicPartitions" request
            auto parse_descri_topic_req = parse_describe_topic_partitions_req(client_fd);
            std::vector<std::string> topic_names = parse_descri_topic_req.topic_names;
            std::sort(topic_names.begin(), topic_names.end());
            response_body = build_describe_topic_partitions_body(topic_names, metadata_manager);
        } else if (api_key == 18) { // "ApiVersions" request
            int16_t req_api_version = static_cast<int16_t>(request_api_api_version_received[0]) << 8
                                    | static_cast<int16_t>(request_api_api_version_received[1]);
            int16_t error_code = 0;
            if (req_api_version > 4 || req_api_version < 0) { 
                error_code = 35;
            }
            LOG_LOCATION << "debug-1" << std::endl;
            response_body = build_api_version_res_body(error_code);
            LOG_LOCATION << "ApiVersions remaining: " << message_size_parsed << std::endl;
            if (message_size_parsed > 0) {
                LOG_LOCATION << "REMAINING message_size: " << message_size_parsed << std::endl;
                std::vector<uint8_t> buff(message_size_parsed);
                recv_all(client_fd, buff.data(), buff.size());
                LOG_LOCATION << "REMAINING message_size: " << message_size_parsed - buff.size() << std::endl;
            }
        } else if (api_key == 1) {
            FetchRequest fetch_request;
            fetch_request.parse(client_fd);
            fetch_request.print();
            if (fetch_request.get_topics_size() > 0) {
                std::vector<std::string> topic_name = fetch_request.get_topic_name_by_uuid(metadata_manager);
                for (size_t i = 0; i < topic_name.size(); i++) {
                    std::string path1 = config.get_log_partition_metadata_path(topic_name[i]);
                    config.read_topic_partition(path1);
                    std::string path2 = config.get_log_partition_path(topic_name[i]);
                    // config.read_topic_partition(path2);
                    fetch_request.fill_recordbatch_from_partition_log(path2);
                }
            }
            response_body = fetch_request.build_fetch_response_body(metadata_manager);
        } else if (api_key == 0) { // Produce API
            LOG_LOCATION << "Received Produce API request" << std::endl;
            Produce::ProduceApi produce_api;
            
            produce_api.parse_produce_request(client_fd, message_size_parsed);
            LOG_LOCATION << "Parse_produce_request DONE" << std::endl;
            produce_api.write_record_batches();
            LOG_LOCATION << "Write_record_batches DONE" << std::endl;
            
            response_body = produce_api.build_produce_response_body();
            LOG_LOCATION << "Build_produce_response_body DONE" << std::endl;
        }
        // build the response
        // 1 message_size
        // 2 header
        // 3 body
        int32_t message_size;
        message_size = response_body.size() + ((api_key == 75 || api_key == 1 || api_key == 0) ? 5 : 4);
        LOG_LOCATION << "message size: "<< message_size << std::endl;
        append_big_endian<int32_t>(response, message_size);
        response.insert(response.end(), correlation_id_received.begin(), correlation_id_received.end());
        if (api_key == 75 || api_key == 1 || api_key == 0) response.push_back((uint8_t)(0x00));
        response.insert(response.end(), response_body.begin(), response_body.end());
        
        send_all(client_fd, response.data(), response.size());
        LOG_LOCATION << "<<<<<<<<<<" << "CLIENT_FD: " << client_fd << "<<<<<<<<<<" << std::endl << std::endl;
    }
    close(client_fd);
}