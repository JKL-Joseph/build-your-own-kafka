#include "../include/produce_api.h"
using namespace Produce;

void ProduceApi::parse_produce_request(int client_fd, int32_t message_size) {
    LOG_LOCATION << "Parsing Produce request" << std::endl;
    int32_t bytes_parsed = 0;
    std::array<uint8_t, 2> buffer_2B;
    std::array<uint8_t, 4> buffer_4B;

    auto request_body = std::make_shared<ProduceRequestBody>();
    // 1 transactional_id
    LOG_LOCATION << "Parsing transactional_id" << std::endl;
    request_body->transactional_id_ = read_compact_nullable_string(client_fd);
    if (request_body->transactional_id_.has_value()) {
        bytes_parsed += uint32_to_unsigned_varint(request_body->transactional_id_.value().size() + 1).size() + request_body->transactional_id_.value().size();
        LOG_LOCATION << "transactional_id: " << request_body->transactional_id_.value() << std::endl;
    } else {
        LOG_LOCATION << "transactional_id: null" << std::endl;
    }
    
    // 2 required_acks
    LOG_LOCATION << "Parsing required_acks" << std::endl;
    recv_all(client_fd, buffer_2B.data(), buffer_2B.size());
    request_body->required_acks_ = read_big_endian<int16_t>(buffer_2B.data());
    bytes_parsed += buffer_2B.size();
    // 3 timeout_ms
    LOG_LOCATION << "Parsing timeout_ms" << std::endl;
    recv_all(client_fd, buffer_4B.data(), buffer_4B.size());
    request_body->timeout_ms_ = read_big_endian<int32_t>(buffer_4B.data());
    bytes_parsed += buffer_4B.size();


    LOG_LOCATION << "transactional_id: " << request_body->transactional_id_ << std::endl;
    LOG_LOCATION << "required_acks: " << request_body->required_acks_ << std::endl;
    LOG_LOCATION << "timeout_ms: " << request_body->timeout_ms_ << std::endl;
}

std::vector<uint8_t> ProduceApi::build_produce_response_body() {

}