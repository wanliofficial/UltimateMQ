#ifndef KAFKA_PROTOCOL_H
#define KAFKA_PROTOCOL_H

#include "KafkaBroker.h"
#include <cstdint>
#include <vector>

namespace Kafka {

std::vector<ProducedRecord> decodeProduceRecords(const std::vector<uint8_t>& messageSet,
                                                  int16_t produceVersion,
                                                  size_t maxMessageBytes,
                                                  bool allowTransactions = false);
std::vector<uint8_t> encodeMessageSet(const std::vector<Record>& records,
                                      int16_t fetchVersion);
//! The encoded size in bytes of a single record as it would appear in a fetch
//! response: a whole record-batch header plus one record when \p fetchVersion
//! uses v2 batches, one legacy message otherwise. Fetch uses it to cut a
//! partition's record list off at the last record that fits the remaining
//! response quota instead of dropping the whole partition.
size_t encodedRecordSize(const Record& record, int16_t fetchVersion);

} // namespace Kafka

#endif
