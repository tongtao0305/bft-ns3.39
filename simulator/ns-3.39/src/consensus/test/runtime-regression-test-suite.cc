#include "ns3/bidl-application.h"
#include "ns3/broadcom-egress-queue.h"
#include "ns3/consensus-experiment.h"
#include "ns3/consensus-transport.h"
#include "ns3/double.h"
#include "ns3/enum.h"
#include "ns3/error-model.h"
#include "ns3/inet-socket-address.h"
#include "ns3/qbb-header.h"
#include "ns3/rdma-driver.h"
#include "ns3/simulator.h"
#include "ns3/switch-mmu.h"
#include "ns3/switch-node.h"
#include "ns3/test.h"

namespace ns3 {

class RuntimeRecordingTransport : public ConsensusTransport {
  public:
    void Start(Ptr<Node> node) override {}
    void Stop() override {}
    void Send(uint32_t peer, Ptr<Packet> packet, const ConsensusTransportMetadata& metadata) override {}
};

class BidlReplayAdmissionTestCase : public TestCase {
  public:
    BidlReplayAdmissionTestCase() : TestCase("BIDL rejects pending and verified hash replays before occupying another sequence") {}
  private:
    void DoRun() override {
        auto application = CreateObject<BidlApplication>();
        application->SetNodeId(100);
        application->SetRole(BIDL_EXECUTOR);
        application->SetSequencerIds({200});
        application->SetOrdererIds({0, 1, 2, 3});
        application->SetExecutorIds({100});
        application->SetTransport(CreateObject<RuntimeRecordingTransport>());
        auto resources = CreateObject<ConsensusResourceModel>();
        resources->SetAttribute("Mode", EnumValue(RESOURCE_QUEUED));
        application->SetResourceModel(resources);
        application->m_running = true;
        ClientRequest first{1000, 1, 256, 1, 101};
        ClientRequest second{1000, 2, 256, 1, 102};
        BidlApplication::SignRequest(first);
        BidlApplication::SignRequest(second);
        auto makeMessage = [](uint64_t sequence, const ClientRequest& request) {
            ConsensusMessage message;
            message.type = ConsensusMessageType::BIDL_TRANSACTION;
            message.senderId = 200;
            message.instanceId = sequence;
            message.payloadSize = request.payloadSize;
            message.clientId = request.clientId;
            message.requestId = request.requestId;
            message.digest = request.digest;
            message.transactionCount = 1;
            message.payloadBytes = BidlApplication::EncodeTransactions({{sequence, request, 1}});
            return message;
        };
        application->VerifyTransaction(makeMessage(1, first));
        application->VerifyTransaction(makeMessage(2, first));
        NS_TEST_ASSERT_MSG_EQ(application->m_verificationPending.count(2), 0, "Pending replay occupied the next sequence");
        application->VerifyTransaction(makeMessage(2, second));
        NS_TEST_ASSERT_MSG_EQ(application->m_verificationDigests.at(2), second.digest, "Replay displaced a genuine transaction");
        Simulator::Stop(MicroSeconds(100));
        Simulator::Run();
        NS_TEST_ASSERT_MSG_EQ(application->m_transactions.at(1).digest, first.digest, "First transaction was lost");
        NS_TEST_ASSERT_MSG_EQ(application->m_transactions.at(2).digest, second.digest, "Genuine next transaction was lost");
        application->VerifyTransaction(makeMessage(3, first));
        NS_TEST_ASSERT_MSG_EQ(application->m_verificationPending.count(3), 0, "Verified replay entered the CPU queue");
        application->StopApplication();
        Simulator::Destroy();
    }
};

class BidlFullBlockCheckTestCase : public TestCase {
  public:
    BidlFullBlockCheckTestCase() : TestCase("Full-block policy waits for matching execution but permits certified gap recovery") {}
  private:
    void DoRun() override {
        auto application = CreateObject<BidlApplication>();
        application->SetRole(BIDL_EXECUTOR);
        application->SetSequencerIds({200});
        application->SetTransport(CreateObject<RuntimeRecordingTransport>());
        application->m_running = true;
        application->m_checkAfterFullExecution = true;
        application->m_transactions[1] = ClientRequest{1000, 1, 256, 1, 101};
        application->m_transactions[2] = ClientRequest{1000, 2, 256, 1, 102};
        BidlBlockState matching;
        matching.blockId = 1;
        matching.transactionCount = 2;
        matching.ordered = true;
        matching.digest = application->ComputeBlockDigest(1, 2);
        application->TryPersist(matching);
        NS_TEST_ASSERT_MSG_EQ(matching.consistencyChecked, false, "Matching branch bypassed full execution");
        application->m_transactions.erase(2);
        application->TryPersist(matching);
        NS_TEST_ASSERT_MSG_EQ(matching.consistencyChecked, true, "Certified gap could not enter recovery");
        NS_TEST_ASSERT_MSG_EQ(matching.requiresReexecution, true, "Missing slot was not classified for recovery");
        application->RequestMissingTransactions(2, 2);
        NS_TEST_ASSERT_MSG_EQ(application->m_gapRequestEvents.count(2), 1, "Executor gap repair was disabled");
        application->StopApplication();
        Simulator::Destroy();
    }
};

class BidlRecoveryAccountingTestCase : public TestCase {
  public:
    BidlRecoveryAccountingTestCase() : TestCase("Certified recovery replaces poisoned bindings, separates first/repeated work, and preserves in-flight execution") {}
  private:
    void DoRun() override {
        for (bool busy : {false, true}) {
            auto application = CreateObject<BidlApplication>();
            application->SetRole(BIDL_EXECUTOR);
            application->SetOrdererIds({0, 1, 2, 3});
            application->SetSequencerIds({200});
            application->SetTransport(CreateObject<RuntimeRecordingTransport>());
            auto resources = CreateObject<ConsensusResourceModel>();
            resources->SetAttribute("Mode", EnumValue(RESOURCE_QUEUED));
            application->SetResourceModel(resources);
            application->m_running = true;
            application->m_checkAfterFullExecution = true;
            ClientRequest first{1000, 1, 256, 1, 101};
            ClientRequest second{1000, 2, 256, 1, 102};
            application->m_transactions[2] = first;
            application->m_digestSequences[first.digest] = 2;
            application->m_transactions[3] = second;
            application->m_digestSequences[second.digest] = 3;
            application->m_highestObservedTransactionSequence = 2;
            auto& block = application->m_blocks[1];
            block.blockId = 1;
            block.transactionCount = 2;
            block.ordered = false;
            block.requiresReexecution = true;
            block.digest = 0;
            block.canonicalTransactions = {{1, first, 1}, {2, second, 1}};
            auto canonical = CreateObject<BidlApplication>();
            canonical->m_transactions[1] = first;
            canonical->m_transactions[2] = second;
            block.digest = canonical->ComputeBlockDigest(1, 2);
            const uint64_t generation = application->m_executionGeneration;
            if (busy) {
                application->m_nextExecutionSequence = 2;
                application->m_executionBusy = true;
                application->m_orderedSequenceBlocks[2] = 1;
                application->m_speculativeIntervals[2] = {Simulator::Now(), Seconds(0)};
                Simulator::Schedule(MicroSeconds(1), &BidlApplication::CompleteTransaction,
                                    application, 2, generation);
            }
            ConsensusMessage ordered;
            ordered.type = ConsensusMessageType::BIDL_ORDERED_BLOCK;
            ordered.instanceId = 1;
            ordered.transactionCount = 2;
            ordered.digest = block.digest;
            ordered.payloadBytes = BidlApplication::EncodeTransactions(block.canonicalTransactions);
            for (uint32_t sender : {0, 1, 2}) {
                ordered.senderId = sender;
                application->HandleExecutorMessage(ordered);
            }
            NS_TEST_ASSERT_MSG_EQ(block.ordered, true, "Ordering quorum was not accepted");
            NS_TEST_ASSERT_MSG_EQ(block.missingAtOrder, 1, "Certified-order snapshot lost the gap");
            NS_TEST_ASSERT_MSG_EQ(block.executedAtOrder, 0, "Snapshot included future execution");
            NS_TEST_ASSERT_MSG_EQ(block.reexecutionScheduled, !busy, "Recovery cancelled or overlapped in-flight execution");
            Simulator::Stop(MilliSeconds(1));
            Simulator::Run();
            NS_TEST_ASSERT_MSG_EQ(block.reexecutionComplete, true, "Certified recovery did not finish");
            NS_TEST_ASSERT_MSG_EQ(application->m_transactions.at(1).digest, first.digest, "Poisoned reverse binding blocked slot one");
            NS_TEST_ASSERT_MSG_EQ(application->m_transactions.at(2).digest, second.digest, "Poisoned slot two was not replaced");
            NS_TEST_ASSERT_MSG_EQ(application->m_digestSequences.at(first.digest), 1, "Reverse binding remained poisoned");
            NS_TEST_ASSERT_MSG_EQ(application->m_transactions.count(3), 0, "A future duplicate survived certified rebinding");
            NS_TEST_ASSERT_MSG_EQ(block.recoveryRepeated, busy ? 1 : 0, "Repeated execution count is incorrect");
            NS_TEST_ASSERT_MSG_EQ(block.recoveryFirst, busy ? 1 : 2, "First execution count is incorrect");
            NS_TEST_ASSERT_MSG_EQ(application->m_executionGeneration, generation, "Recovery invalidated unrelated callbacks globally");
            application->StopApplication();
            Simulator::Destroy();
        }
    }
};

class RdmaCompletedAckTestCase : public TestCase {
  public:
    RdmaCompletedAckTestCase() : TestCase("Final marked ACK never restarts timers or completes a QP twice") {}
  private:
    void Completed(Ptr<RdmaQueuePair> queuePair) { ++m_completed; }
    void AppCompleted() { ++m_appCompleted; }
    void DoRun() override {
        for (bool marked : {false, true}) {
            m_completed = m_appCompleted = 0;
            auto node = CreateObject<Node>();
            node->SetNodeType(0);
            auto device = CreateObject<QbbNetDevice>();
            device->SetNode(node);
            device->SetQueue(CreateObject<BEgressQueue>());
            auto hardware = CreateObject<RdmaHw>();
            hardware->SetNode(node);
            hardware->m_cc_mode = 1;
            hardware->m_ack_interval = 1;
            hardware->SetAttribute("AlphaResumInterval", DoubleValue(1.0));
            hardware->m_nic.emplace_back(device);
            hardware->m_nic.back().qpGrp = CreateObject<RdmaQueuePairGroup>();
            hardware->Setup(MakeCallback(&RdmaCompletedAckTestCase::Completed, this));
            auto queuePair = CreateObject<RdmaQueuePair>(3, Ipv4Address("10.0.0.1"), Ipv4Address("10.0.0.2"), 100, 200);
            queuePair->SetSize(100);
            queuePair->m_rate = DataRate("10Gbps");
            queuePair->SetAppNotifyCallback(MakeCallback(&RdmaCompletedAckTestCase::AppCompleted, this));
            hardware->m_qpMap[RdmaHw::GetQpKey(queuePair->dip.Get(), queuePair->sport, 3)] = queuePair;
            hardware->m_rtTable[queuePair->dip.Get()] = {0};
            CustomHeader header;
            header.l3Prot = 0xFC;
            header.sip = queuePair->dip.Get();
            header.ack.pg = 3;
            header.ack.dport = 100;
            header.ack.seq = 100;
            header.ack.flags = marked ? (1 << qbbHeader::FLAG_CNP) : 0;
            hardware->ReceiveAck(Create<Packet>(), header);
            hardware->QpComplete(queuePair);
            hardware->cnp_received_mlx(queuePair);
            Simulator::Stop(MicroSeconds(100));
            Simulator::Run();
            NS_TEST_ASSERT_MSG_EQ(m_completed, 1, "QP completed more than once");
            NS_TEST_ASSERT_MSG_EQ(m_appCompleted, 1, "Application completion was duplicated");
            NS_TEST_ASSERT_MSG_EQ(hardware->m_qpMap.empty(), true, "Completed QP remains registered");
            NS_TEST_ASSERT_MSG_EQ(queuePair->mlx.m_eventUpdateAlpha.IsExpired(), true, "Alpha timer survived completion");
            NS_TEST_ASSERT_MSG_EQ(queuePair->mlx.m_eventDecreaseRate.IsExpired(), true, "Decrease timer survived completion");
            NS_TEST_ASSERT_MSG_EQ(queuePair->mlx.m_rpTimer.IsExpired(), true, "Rate timer survived completion");
            Simulator::Destroy();
        }
    }
    uint32_t m_completed{0};
    uint32_t m_appCompleted{0};
};

class RuntimeMessageTestCase : public TestCase {
  public:
    RuntimeMessageTestCase() : TestCase("Header-only decoding avoids payload allocation and preserves extension stripping") {}
  private:
    void DoRun() override {
        ConsensusMessage message;
        message.type = ConsensusMessageType::RDMA_BACKGROUND_FLOW;
        message.payloadBytes.assign(8192, 37);
        message.iorsPresent = true;
        message.iorsMarked = true;
        auto packet = message.ToPacket();
        ConsensusMessage decoded;
        decoded.payloadBytes.assign(100, 1);
        NS_TEST_ASSERT_MSG_EQ(ConsensusMessage::FromPacket(packet, decoded, false), true, "Header-only decode failed");
        NS_TEST_ASSERT_MSG_EQ(decoded.payloadBytes.empty(), true, "Header-only decode retained payload");
        NS_TEST_ASSERT_MSG_EQ(decoded.payloadSize, 8192, "Logical payload length changed");
        ConsensusMessage::StripIorsExtension(packet);
        NS_TEST_ASSERT_MSG_EQ(ConsensusMessage::FromPacket(packet, decoded), true, "Stripped frame is invalid");
        NS_TEST_ASSERT_MSG_EQ(decoded.iorsPresent, false, "Extension survived stripping");
        NS_TEST_ASSERT_MSG_EQ((decoded.payloadBytes == message.payloadBytes), true, "Stripping changed payload bytes");
    }
};

class RuntimeTransportTestCase : public TestCase {
  public:
    RuntimeTransportTestCase() : TestCase("Shared RDMA hardware keeps transport ports distinct and cancels owned QPs") {}
  private:
    void Receive(uint32_t peer, Ptr<Packet> packet) { ++m_delivered; }
    void Send(Ptr<RdmaConsensusTransport> transport, uint32_t sender, uint32_t bytes) {
        ConsensusMessage message;
        message.senderId = sender;
        message.receiverId = 2;
        message.type = ConsensusMessageType::PRE_PREPARE;
        message.payloadSize = bytes;
        transport->Send(2, message.ToPacket(), ConsensusTransportMetadata::FromMessage(message));
    }
    void SendConcurrent(Ptr<RdmaConsensusTransport> first, Ptr<RdmaConsensusTransport> second, Ptr<RdmaHw> hardware) {
        Send(first, 1, 4096);
        Send(first, 1, 4096);
        Send(second, 3, 4096);
        Simulator::ScheduleNow(&RuntimeTransportTestCase::CheckConcurrent, this, hardware);
    }
    void CheckConcurrent(Ptr<RdmaHw> hardware) {
        NS_TEST_ASSERT_MSG_EQ(hardware->m_qpMap.size(), 3, "One transport overwrote another transport's QP");
        for (const auto& entry : hardware->m_qpMap)
            NS_TEST_ASSERT_MSG_EQ(entry.second->rates.empty(), true, "Non-PowerTCP traffic retained per-packet timestamp history");
    }
    void Cancel(Ptr<RdmaConsensusTransport> transport, Ptr<RdmaHw> hardware) {
        Send(transport, 1, 10000000);
        Simulator::ScheduleNow(&RuntimeTransportTestCase::StopAndCheck, this, transport, hardware);
    }
    void StopAndCheck(Ptr<RdmaConsensusTransport> transport, Ptr<RdmaHw> hardware) {
        NS_TEST_ASSERT_MSG_EQ(hardware->m_qpMap.size(), 1, "Cancellation did not exercise a live QP");
        auto queuePair = hardware->m_qpMap.begin()->second;
        transport->Stop();
        NS_TEST_ASSERT_MSG_EQ(hardware->m_qpMap.empty(), true, "Stopped transport retained a live QP");
        NS_TEST_ASSERT_MSG_EQ(hardware->IsQpPortAvailable(queuePair->dip.Get(), queuePair->sport, queuePair->m_pg),
                              false, "Cancelled port can be reused before stale feedback drains");
    }
    void DoRun() override {
        ConsensusExperimentConfig config;
        config.ApplyPreset("pbft-rdma");
        config.topology = "qbb-star";
        auto topology = config.BuildTopology(2);
        auto first = CreateObject<RdmaConsensusTransport>();
        auto second = CreateObject<RdmaConsensusTransport>();
        auto receiver = CreateObject<RdmaConsensusTransport>();
        auto source = topology.endpointInterfaces.GetAddress(0);
        auto destination = topology.endpointInterfaces.GetAddress(1);
        first->SetLocalEndpoint(1, InetSocketAddress(source, 9200));
        second->SetLocalEndpoint(3, InetSocketAddress(source, 9201));
        receiver->SetLocalEndpoint(2, InetSocketAddress(destination, 9200));
        first->SetPeerAddress(2, InetSocketAddress(destination, 9200));
        second->SetPeerAddress(2, InetSocketAddress(destination, 9200));
        receiver->SetReceiveCallback(MakeCallback(&RuntimeTransportTestCase::Receive, this));
        first->Start(topology.endpoints.Get(0));
        second->Start(topology.endpoints.Get(0));
        receiver->Start(topology.endpoints.Get(1));
        auto hardware = topology.endpoints.Get(0)->GetObject<RdmaDriver>()->m_rdma;
        Simulator::Schedule(MilliSeconds(1), &RuntimeTransportTestCase::SendConcurrent, this, first, second, hardware);
        Simulator::Schedule(MilliSeconds(2), &RuntimeTransportTestCase::Cancel, this, first, hardware);
        Simulator::Stop(MilliSeconds(3));
        Simulator::Run();
        NS_TEST_ASSERT_MSG_EQ(m_delivered, 3, "Concurrent messages were lost or cancelled payload was delivered");
        first->Stop();
        second->Stop();
        receiver->Stop();
        Simulator::Destroy();
    }
    uint32_t m_delivered{0};
};

class RuntimeDropModel : public ErrorModel {
  public:
    uint32_t mode{0};
    uint32_t dropped{0};
  private:
    bool DoCorrupt(Ptr<Packet> packet) override {
        CustomHeader header(CustomHeader::L2_Header | CustomHeader::L3_Header | CustomHeader::L4_Header);
        packet->PeekHeader(header);
        bool matches = mode == 3 ? header.l3Prot == 0x11 :
                       mode == 2 ? header.l3Prot == 0xFC && header.ack.seq == 4162 :
                       header.l3Prot == 0x11 && header.udp.seq == (mode == 0 ? 0u : 2800u);
        if (matches && (dropped == 0 || mode == 3)) {
            ++dropped;
            return true;
        }
        return false;
    }
    void DoReset() override { dropped = 0; }
};

class RdmaLossRecoveryTestCase : public TestCase {
  public:
    RdmaLossRecoveryTestCase() : TestCase("RDMA recovers first/tail data and final ACK loss without duplicate delivery; permanent loss fails explicitly") {}
  private:
    void Receive(uint32_t peer, Ptr<Packet> packet) {
        ConsensusMessage message;
        NS_TEST_ASSERT_MSG_EQ(ConsensusMessage::FromPacket(packet, message, false), true, "Compact background frame is invalid");
        NS_TEST_ASSERT_MSG_EQ(message.payloadSize, 4096, "Compact receive changed the logical flow size");
        ++m_delivered;
    }
    void Send(Ptr<RdmaConsensusTransport> transport) {
        ConsensusMessage message;
        message.senderId = 1;
        message.receiverId = 2;
        message.type = ConsensusMessageType::RDMA_BACKGROUND_FLOW;
        message.payloadSize = 4096;
        transport->Send(2, message.ToPacket(), ConsensusTransportMetadata::FromMessage(message));
    }
    void DoRun() override {
        for (uint32_t mode = 0; mode < 4; ++mode) {
            m_delivered = 0;
            ConsensusExperimentConfig config;
            config.ApplyPreset("pbft-rdma");
            config.topology = "qbb-star";
            config.rdmaMtu = 1400;
            auto topology = config.BuildTopology(2);
            auto sender = CreateObject<RdmaConsensusTransport>();
            auto receiver = CreateObject<RdmaConsensusTransport>();
            sender->SetLocalEndpoint(1, InetSocketAddress(topology.endpointInterfaces.GetAddress(0), 9200));
            receiver->SetLocalEndpoint(2, InetSocketAddress(topology.endpointInterfaces.GetAddress(1), 9200));
            sender->SetPeerAddress(2, InetSocketAddress(topology.endpointInterfaces.GetAddress(1), 9200));
            receiver->SetReceiveCallback(MakeCallback(&RdmaLossRecoveryTestCase::Receive, this));
            sender->Start(topology.endpoints.Get(0));
            receiver->Start(topology.endpoints.Get(1));
            auto hardware = topology.endpoints.Get(0)->GetObject<RdmaDriver>()->m_rdma;
            hardware->m_retransmitTimeout = MicroSeconds(100);
            hardware->m_maxTimeoutRetries = 2;
            auto error = CreateObject<RuntimeDropModel>();
            error->mode = mode;
            auto endpoint = topology.endpoints.Get(mode == 2 ? 0 : 1);
            for (uint32_t index = 0; index < endpoint->GetNDevices(); ++index) {
                auto device = DynamicCast<QbbNetDevice>(endpoint->GetDevice(index));
                if (device) device->SetReceiveErrorModel(error);
            }
            Simulator::Schedule(MilliSeconds(1), &RdmaLossRecoveryTestCase::Send, this, sender);
            Simulator::Stop(MilliSeconds(5));
            Simulator::Run();
            NS_TEST_ASSERT_MSG_GT(error->dropped, 0, "Loss injection did not exercise the selected path");
            NS_TEST_ASSERT_MSG_EQ(m_delivered, (mode == 3 ? 0 : 1), "Recovered flow was lost or delivered twice");
            if (mode != 0) NS_TEST_ASSERT_MSG_GT(hardware->m_timeoutRetransmissions, 0, "No-feedback recovery did not run");
            NS_TEST_ASSERT_MSG_EQ(hardware->m_failedQueuePairs, (mode == 3 ? 1 : 0), "Terminal failure was hidden or successful recovery failed");
            NS_TEST_ASSERT_MSG_EQ(hardware->m_qpMap.empty(), true, "Recovery left a stuck sender QP");
            sender->Stop();
            receiver->Stop();
            Simulator::Destroy();
        }
    }
    uint32_t m_delivered{0};
};

class RdmaStaleAckTestCase : public TestCase {
  public:
    RdmaStaleAckTestCase() : TestCase("A stale tagged ACK cannot acknowledge a reused source port") {}
  private:
    void DoRun() override {
        auto hardware = CreateObject<RdmaHw>();
        auto queuePair = CreateObject<RdmaQueuePair>(3, Ipv4Address("10.0.0.1"), Ipv4Address("10.0.0.2"), 100, 200);
        queuePair->m_flowId = 2;
        queuePair->SetSize(100);
        hardware->m_qpMap[RdmaHw::GetQpKey(queuePair->dip.Get(), 100, 3)] = queuePair;
        CustomHeader header;
        header.sip = queuePair->dip.Get();
        header.ack.dport = 100;
        header.ack.pg = 3;
        header.ack.seq = 100;
        auto packet = Create<Packet>();
        RdmaFlowIdTag tag;
        tag.flowId = 1;
        packet->AddPacketTag(tag);
        hardware->ReceiveAck(packet, header);
        NS_TEST_ASSERT_MSG_EQ(queuePair->snd_una, 0, "Stale ACK completed the new flow");
        NS_TEST_ASSERT_MSG_EQ(hardware->m_unmatchedFeedbackCount, 1, "Stale ACK was not counted");
        hardware->CancelQueuePair(queuePair);
    }
};

class LosslessAdmissionTestCase : public TestCase {
  public:
    LosslessAdmissionTestCase() : TestCase("Lossless egress uses ingress/headroom accounting rather than premature lossy thresholds") {}
  private:
    void DoRun() override {
        auto mmu = CreateObject<SwitchMmu>();
        mmu->SetBufferPool(65536);
        mmu->SetIngressPool(61440);
        mmu->SetEgressLosslessPool(65536);
        mmu->SetHeadroom(4096, 1, 3);
        mmu->SetAlphaEgress(0, 1, 3);
        NS_TEST_ASSERT_MSG_EQ(mmu->CheckEgressAdmission(1, 3, 1400, 0, 0), true, "Lossless packet incorrectly uses egress drop threshold");
        mmu->UpdateIngressAdmission(1, 3, 65536, 0, 0);
        NS_TEST_ASSERT_MSG_EQ(mmu->CheckIngressAdmission(1, 3, 1400, 0, 0), false, "Physical buffer capacity was bypassed");
    }
};

class LazyDcqcnTestCase : public TestCase {
  public:
    LazyDcqcnTestCase() : TestCase("Idle DCQCN timer coalescing preserves rates, alpha and slot phase") {}
  private:
    struct Sample { uint64_t rate; double alpha; };
    void SampleState(Ptr<RdmaHw> hardware, Ptr<RdmaQueuePair> queuePair) {
        hardware->AdvanceIdleAlpha(queuePair);
        m_samples.push_back({queuePair->m_rate.GetBitRate(), queuePair->mlx.m_alpha});
    }
    void DoRun() override {
        std::vector<Sample> reference;
        uint64_t referenceEvents = 0;
        for (bool lazy : {false, true}) {
            m_samples.clear();
            auto hardware = CreateObject<RdmaHw>();
            hardware->m_lazyDcqcnTimers = lazy;
            hardware->m_alpha_resume_interval = 1;
            hardware->m_rateDecreaseInterval = 4;
            hardware->m_rpgTimeReset = 300;
            auto device = CreateObject<QbbNetDevice>();
            device->SetDataRate(DataRate("10Gbps"));
            hardware->m_nic.emplace_back(device);
            auto queuePair = CreateObject<RdmaQueuePair>(3, Ipv4Address("10.0.0.1"), Ipv4Address("10.0.0.2"), 100, 200);
            queuePair->SetSize(1000000);
            queuePair->m_rate = queuePair->m_max_rate = DataRate("10Gbps");
            queuePair->mlx.m_targetRate = queuePair->m_rate;
            hardware->m_rtTable[queuePair->dip.Get()] = {0};
            for (uint64_t stamp : {17, 1800, 4300, 7700, 301200})
                Simulator::Schedule(NanoSeconds(stamp), &RdmaHw::cnp_received_mlx, hardware, queuePair);
            for (uint64_t stamp : {5000, 12345, 45678, 301111, 1000123, 5000123, 10000000})
                Simulator::Schedule(NanoSeconds(stamp), &LazyDcqcnTestCase::SampleState, this, hardware, queuePair);
            Simulator::Stop(MilliSeconds(11));
            Simulator::Run();
            if (!lazy) {
                reference = m_samples;
                referenceEvents = Simulator::GetEventCount();
            } else {
                NS_TEST_ASSERT_MSG_EQ(m_samples.size(), reference.size(), "Sample trajectory is incomplete");
                for (uint32_t index = 0; index < reference.size(); ++index) {
                    NS_TEST_ASSERT_MSG_EQ_TOL(m_samples[index].rate, reference[index].rate, 10, "Coalescing changed the sending rate");
                    NS_TEST_ASSERT_MSG_EQ_TOL(m_samples[index].alpha, reference[index].alpha, 1e-12, "Coalescing changed alpha decay");
                }
                NS_TEST_ASSERT_MSG_LT(Simulator::GetEventCount() * 20, referenceEvents, "Idle timer event count was not reduced");
            }
            hardware->CancelQueuePair(queuePair);
            Simulator::Destroy();
        }
    }
    std::vector<Sample> m_samples;
};

class UnnumberedPfcTestCase : public TestCase {
  public:
    UnnumberedPfcTestCase() : TestCase("PFC works on a layer-two switch port without an IPv4 address") {}
  private:
    void Sent(uint32_t event) { if (event == 2) ++m_pauses; }
    void DoRun() override {
        ConsensusExperimentConfig config;
        config.ApplyPreset("pbft-rdma");
        config.topology = "qbb-star";
        auto topology = config.BuildTopology(2);
        bool exercised = false;
        for (uint32_t node = 0; node < topology.switches.GetN(); ++node) {
            auto switchNode = topology.switches.Get(node);
            for (uint32_t index = 0; index < switchNode->GetNDevices(); ++index) {
                auto device = DynamicCast<QbbNetDevice>(switchNode->GetDevice(index));
                if (!device) continue;
                auto ipv4 = switchNode->GetObject<Ipv4>();
                int32_t interface = ipv4 ? ipv4->GetInterfaceForDevice(device) : -1;
                if (interface >= 0 && ipv4->GetNAddresses(interface) != 0) continue;
                device->TraceConnectWithoutContext("QbbPfc", MakeCallback(&UnnumberedPfcTestCase::Sent, this));
                device->SendPfc(3, 0);
                exercised = true;
            }
        }
        Simulator::Stop(MilliSeconds(1));
        Simulator::Run();
        NS_TEST_ASSERT_MSG_EQ(exercised, true, "No unnumbered switch port was tested");
        NS_TEST_ASSERT_MSG_GT(m_pauses, 0, "No PFC pause was sent");
        Simulator::Destroy();
    }
    uint32_t m_pauses{0};
};

class CongestedRdmaCompletionTestCase : public TestCase {
  public:
    CongestedRdmaCompletionTestCase() : TestCase("Oversubscribed RDMA senders drain completely with PFC and bounded QP credits") {}
  private:
    void Receive(uint32_t peer, Ptr<Packet> packet) { ++m_delivered; }
    void Pfc(uint32_t event) { if (event == 2) ++m_pauses; }
    void Send(Ptr<RdmaConsensusTransport> transport, uint32_t sender) {
        for (uint32_t index = 0; index < 100; ++index) {
            ConsensusMessage message;
            message.senderId = sender;
            message.receiverId = 3;
            message.instanceId = index + 1;
            message.type = ConsensusMessageType::RDMA_BACKGROUND_FLOW;
            message.payloadSize = 100000;
            transport->Send(3, message.ToPacket(), ConsensusTransportMetadata::FromMessage(message));
        }
    }
    void DoRun() override {
        ConsensusExperimentConfig config;
        config.ApplyPreset("pbft-rdma");
        config.topology = "qbb-star";
        config.switchBufferBytes = 1048576;
        config.pfcHeadroomBytes = 131072;
        config.rdmaMaxActiveQueuePairs = 32;
        auto topology = config.BuildTopology(3);
        std::vector<Ptr<RdmaConsensusTransport>> transports;
        for (uint32_t index = 0; index < 3; ++index) {
            auto transport = CreateObject<RdmaConsensusTransport>();
            transport->SetLocalEndpoint(index + 1, InetSocketAddress(topology.endpointInterfaces.GetAddress(index), 9200));
            transport->SetPeerAddress(3, InetSocketAddress(topology.endpointInterfaces.GetAddress(2), 9200));
            transport->SetReceiveCallback(MakeCallback(&CongestedRdmaCompletionTestCase::Receive, this));
            transport->Start(topology.endpoints.Get(index));
            transports.push_back(transport);
        }
        for (uint32_t node = 0; node < topology.switches.GetN(); ++node) {
            auto switchNode = topology.switches.Get(node);
            for (uint32_t index = 0; index < switchNode->GetNDevices(); ++index) {
                auto device = DynamicCast<QbbNetDevice>(switchNode->GetDevice(index));
                if (device) device->TraceConnectWithoutContext("QbbPfc", MakeCallback(&CongestedRdmaCompletionTestCase::Pfc, this));
            }
        }
        Simulator::Schedule(MilliSeconds(1), &CongestedRdmaCompletionTestCase::Send, this, transports[0], 1);
        Simulator::Schedule(MilliSeconds(1), &CongestedRdmaCompletionTestCase::Send, this, transports[1], 2);
        Simulator::Stop(MilliSeconds(500));
        Simulator::Run();
        NS_TEST_ASSERT_MSG_EQ(m_delivered, 200, "Congestion left incomplete or duplicated background flows");
        NS_TEST_ASSERT_MSG_GT(m_pauses, 0, "Test did not exercise PFC backpressure");
        for (uint32_t index = 0; index < 3; ++index) {
            auto hardware = topology.endpoints.Get(index)->GetObject<RdmaDriver>()->m_rdma;
            NS_TEST_ASSERT_MSG_EQ(hardware->m_failedQueuePairs, 0, "Congestion exhausted the recovery budget");
            NS_TEST_ASSERT_MSG_EQ(hardware->m_qpMap.empty(), true, "Congestion retained active sender QPs");
            transports[index]->Stop();
        }
        Simulator::Destroy();
    }
    uint32_t m_delivered{0};
    uint32_t m_pauses{0};
};

class IorsBindingIsolationTestCase : public TestCase {
  public:
    IorsBindingIsolationTestCase() : TestCase("IORS conflicts and already marked packets never change binding state") {}
  private:
    ConsensusMessage Inspect(Ptr<SwitchNode> node, uint64_t sequence, uint64_t digest, bool marked = false,
                             uint64_t requestId = 0) {
        ConsensusMessage message;
        message.type = ConsensusMessageType::BIDL_TRANSACTION;
        message.instanceId = sequence;
        message.digest = digest;
        message.clientId = 1000;
        message.requestId = requestId == 0 ? sequence : requestId;
        message.iorsPresent = true;
        message.iorsMarked = marked;
        auto packet = message.ToPacket();
        CustomHeader header;
        node->IorsInspect(packet, header, 0);
        ConsensusMessage::FromPacket(packet, message);
        return message;
    }
    void CheckUnchanged(Ptr<SwitchNode> node, const std::map<SwitchNode::IorsKey, SwitchNode::IorsEntry>& entries,
                        const std::map<uint64_t, std::pair<SwitchNode::IorsKey, Time>>& fingerprints) {
        NS_TEST_ASSERT_MSG_EQ(node->m_iorsEntries.size(), entries.size(), "Conflict inserted a binding");
        NS_TEST_ASSERT_MSG_EQ((node->m_iorsFingerprints == fingerprints), true, "Conflict changed fingerprint state");
        for (const auto& binding : entries) {
            auto found = node->m_iorsEntries.find(binding.first);
            NS_TEST_ASSERT_MSG_EQ((found != node->m_iorsEntries.end()), true, "Conflict removed a binding");
            if (found == node->m_iorsEntries.end()) continue;
            NS_TEST_ASSERT_MSG_EQ(found->second.value, binding.second.value, "Conflict overwrote a binding");
            NS_TEST_ASSERT_MSG_EQ(found->second.expires, binding.second.expires, "Conflict refreshed a binding");
        }
    }
    void DoRun() override {
        auto node = CreateObject<SwitchNode>();
        node->m_iorsMode = 1;
        NS_TEST_ASSERT_MSG_EQ(Inspect(node, 1, 101).iorsMarked, false, "Initial legal packet was marked");
        auto entries = node->m_iorsEntries;
        auto fingerprints = node->m_iorsFingerprints;
        NS_TEST_ASSERT_MSG_EQ(Inspect(node, 2, 101).iorsMarked, true, "Digest replay was not marked");
        CheckUnchanged(node, entries, fingerprints);
        NS_TEST_ASSERT_MSG_EQ(Inspect(node, 2, 102).iorsMarked, false, "Replay poisoned the next legal sequence");
        entries = node->m_iorsEntries;
        fingerprints = node->m_iorsFingerprints;
        NS_TEST_ASSERT_MSG_EQ(Inspect(node, 1, 103).iorsMarked, true, "Sequence conflict was not marked");
        CheckUnchanged(node, entries, fingerprints);
        NS_TEST_ASSERT_MSG_EQ(Inspect(node, 3, 103).iorsMarked, false, "Sequence conflict poisoned a new digest");
        entries = node->m_iorsEntries;
        fingerprints = node->m_iorsFingerprints;
        NS_TEST_ASSERT_MSG_EQ(Inspect(node, 4, 104, true).iorsMarked, true, "An existing mark was lost");
        CheckUnchanged(node, entries, fingerprints);
        NS_TEST_ASSERT_MSG_EQ(Inspect(node, 4, 105).iorsMarked, false, "An already marked packet poisoned downstream state");
        NS_TEST_ASSERT_MSG_EQ(node->GetIorsAlreadyMarked(), 1, "Already marked packet was not bypassed");
        NS_TEST_ASSERT_MSG_EQ(Inspect(node, 5, 106, false, 1).iorsMarked, false,
                              "Client-to-sequence bookkeeping incorrectly triggered a mark");
        NS_TEST_ASSERT_MSG_EQ(node->m_iorsEntries.at(SwitchNode::IorsKey{1, 0, 1, 1000}).value, 1,
                              "Client bookkeeping overwrote an existing binding");
        auto downstream = CreateObject<SwitchNode>();
        downstream->m_iorsMode = 1;
        Inspect(downstream, 1, 101, true);
        NS_TEST_ASSERT_MSG_EQ(downstream->m_iorsEntries.empty(), true, "Downstream switch learned from a marked packet");
        NS_TEST_ASSERT_MSG_EQ(downstream->m_iorsFingerprints.empty(), true, "Marked packet created a downstream fingerprint");
        auto full = CreateObject<SwitchNode>();
        full->m_iorsMode = 1;
        full->m_iorsCapacity = 4;
        Inspect(full, 1, 101);
        entries = full->m_iorsEntries;
        fingerprints = full->m_iorsFingerprints;
        NS_TEST_ASSERT_MSG_EQ(Inspect(full, 2, 102).iorsMarked, false, "Capacity bypass incorrectly marked a packet");
        CheckUnchanged(full, entries, fingerprints);
        NS_TEST_ASSERT_MSG_GT(full->GetIorsCapacityBypass(), 0, "Capacity fallback was not exercised");
        auto collision = CreateObject<SwitchNode>();
        collision->m_iorsMode = 1;
        collision->m_iorsFingerprintBits = 1;
        Inspect(collision, 1, 101);
        NS_TEST_ASSERT_MSG_GT(collision->GetIorsCollisionBypass(), 0, "Pair fingerprint collision was not exercised");
        NS_TEST_ASSERT_MSG_EQ(collision->m_iorsEntries.empty(), true, "Fingerprint bypass inserted half a binding pair");
        NS_TEST_ASSERT_MSG_EQ(collision->m_iorsFingerprints.empty(), true, "Fingerprint bypass changed binding ownership");
        Simulator::Destroy();
    }
};

class RuntimeRegressionTestSuite : public TestSuite {
  public:
    RuntimeRegressionTestSuite() : TestSuite("consensus-runtime", Type::UNIT) {
        AddTestCase(new RdmaCompletedAckTestCase(), TestCase::QUICK);
        AddTestCase(new BidlReplayAdmissionTestCase(), TestCase::QUICK);
        AddTestCase(new BidlFullBlockCheckTestCase(), TestCase::QUICK);
        AddTestCase(new BidlRecoveryAccountingTestCase(), TestCase::QUICK);
        AddTestCase(new RuntimeMessageTestCase(), TestCase::QUICK);
        AddTestCase(new RuntimeTransportTestCase(), TestCase::QUICK);
        AddTestCase(new RdmaLossRecoveryTestCase(), TestCase::QUICK);
        AddTestCase(new RdmaStaleAckTestCase(), TestCase::QUICK);
        AddTestCase(new LosslessAdmissionTestCase(), TestCase::QUICK);
        AddTestCase(new LazyDcqcnTestCase(), TestCase::QUICK);
        AddTestCase(new UnnumberedPfcTestCase(), TestCase::QUICK);
        AddTestCase(new CongestedRdmaCompletionTestCase(), TestCase::QUICK);
        AddTestCase(new IorsBindingIsolationTestCase(), TestCase::QUICK);
    }
};

static RuntimeRegressionTestSuite runtimeRegressionTestSuite;

}
