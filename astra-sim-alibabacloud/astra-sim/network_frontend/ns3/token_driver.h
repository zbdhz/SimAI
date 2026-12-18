#pragma once
#include <sys/resource.h>

#include <algorithm>
#include <array>
#include <chrono>
#include <deque>
#include <fstream>
#include <numeric>
#include <queue>
#include <random>
#include <set>
#include <sstream>
#include <stdexcept>

// Included only by the ns-3 entry translation unit. All state belongs to one
// simulator, using the default single-threaded event scheduler.
namespace token {
using namespace std;
using namespace ns3;
using Tick = uint64_t;
Tick now() { return Simulator::Now().GetNanoSeconds(); }
template <class F>
void later(Tick t, F fn) {
  Simulator::Schedule(NanoSeconds(t), fn);
}
void check(bool ok, const string &msg) {
  if (!ok) throw runtime_error(msg + " @" + to_string(now()));
}
map<string, string> cfg;
int opt(const string &k) { return stoi(cfg.at(k)); }
int G, H, P, K, B, roundId = -1, cap, windowSize, leafRanks;
bool d1, dip, full, chunkVisible;
string transport, policy, combine;
Tick recordSize[2], roundStart;
ifstream input;
ofstream services, goodput, nicTime, stages, chunks, events, results, planes, queues, recovery,
    resources;
struct Stage {
  Tick start = 0, first = 0, last = 0, rx = 0, ack = 0, done = 0, bytes = 0, wire = 0, control = 0;
  int rank = -1;
} stage[2];
struct Group {
  int id, proxy, mode;
  vector<pair<int, int>> slots;  // (execution rank, top-k slot)
  uint64_t inputs = 0, mask = 0, value = 0;
  Tick ready = 0;
};
struct Token {
  int src, idx;
  Tick ready;
  vector<int> groups;
  uint64_t mask = 0, value = 0;
  Tick finalReady = 0;
};
vector<Token> tokens;
vector<Group> groups;
const char *modeName[] = {"local", "direct", "pxn"};
const char *stageName[] = {"D", "C"};
struct Block {
  int src, dst, stage, mode;
  vector<int> ids;  // references into this round's immutable groups
  Tick progress = 0, ready = 0, post = 0, first = 0, last = 0, rx = 0, bytes = 0, wire = 0;
  int seq = 0, index = 0, plane = 0, sport = 0, txIf = 0, rxIf = 0, spine = -1, visible = 0,
      hops = 0;
};
struct Request {
  int round = -1, seq = -1, index = 0;
};
struct Rank {
  Tick tx = 0, rx = 0;
  int active = 0;
  bool posting = false;
  deque<Block> pending;
  set<int> locked;
  vector<int> compute;
  int local = 0, remote = 0, remainingRemote = 0;
  vector<bool> cores;
  bool scheduled = false;
};
struct Port {
  int peer = -1, plane = -1, spine = -1;
  Tick rate = 0, depth = 0;
};
struct Load {
  Tick bytes = 0, wire = 0, blocks = 0, packets = 0;
};
struct Queue {
  Tick in = 0, out = 0, busy = 0, peak = 0, ce = 0;
  set<int> sources;
};
vector<Rank> ranks;
vector<vector<Port>> ports;
vector<vector<int>> nic;
vector<vector<Load>> loads;
map<tuple<Tick, int, int>, Queue> qstats;
map<tuple<Tick, int, int>, Tick> ingress;
map<tuple<Tick, int, int>, Tick> injection;
map<tuple<Tick, int, int>, Tick> hot;
int hotRank;
int binNs;
vector<Request> requests;
vector<int> sports;
unordered_map<uint64_t, Block> live;
int delivered = 0, finals = 0, peakLive = 0;
bool finished = false, draining = false;
uint64_t flow(int a, int b, int sport) { return ((uint64_t(a) * G + b) << 16) | sport; }
uint32_t mix(uint32_t x) {
  x ^= x >> 16;
  x *= 0x7feb352d;
  x ^= x >> 15;
  x *= 0x846ca68b;
  return x ^ (x >> 16);
}
int seed;
void trace(int j, const char *what, int rank, Tick mask) {
  auto &g = groups[j];
  auto &t = tokens[g.id];
  if (full || (t.src == 0 && t.idx < 2))
    events << roundId << ',' << t.src << ',' << t.idx << ',' << what << ',' << now() << ',' << rank
           << ',' << mask << ',' << modeName[g.mode] << '\n';
}
void pump(int);
void visible(int j, int s);
void drain();
void beginRound();
void submit(Block b);
#include "token_fault.h"
#include "token_schedule.h"

void bindPorts() {
  ifstream in("ports.csv");
  string line;
  getline(in, line);
  ports.resize(node_num);
  nic.assign(G, vector<int>(P, -1));
  for (unsigned a = 0; a < node_num; ++a) ports[a].resize(n.Get(a)->GetNDevices());
  unsigned count = 0;
  while (getline(in, line)) {
    replace(line.begin(), line.end(), ',', ' ');
    istringstream row(line);
    int a, b, p, l, s, i;
    Tick rate, delay;
    string role;
    check(bool(row >> a >> b >> role >> p >> l >> s >> rate >> delay >> i), "ports");
    auto &link = nbr2if.at(n.Get(a)).at(n.Get(b));
    auto &port = ports.at(a).at(i);
    check(port.peer == -1 && link.idx == uint32_t(i) && link.bw == rate && link.delay == delay,
          "physical port mismatch");
    port = {b, p, s, rate, 0};
    if (a < G && p >= 0) nic[a].at(p) = i;
    count++;
  }
  check(count == link_num * 2, "port count");
  for (int i = 0; i < G; i++) {
    check(ip_to_node_id(serverAddress[i]) == unsigned(i), "IP mapping");
    for (int v : nic[i]) check(v > 0, "missing NIC");
  }
}
uint32_t device(uint32_t id, uint16_t service) { return nic.at(id).at(service - 100); }
Block &packet(const CustomHeader &ch) {
  return live.at(flow((ch.sip >> 8) & 65535, (ch.dip >> 8) & 65535, ch.udp.sport));
}
void onTx(Ptr<RdmaQueuePair> q, uint32_t i, uint32_t size) {
  auto &b = live.at(flow(q->m_src, q->m_dest, q->sport));
  check(nic[b.src][b.plane] == int(i), "wrong tx port");
  auto &s = stage[b.stage];
  if (!s.first) s.first = now();
  if (!b.first) b.first = now();
  s.wire += size;
  b.txIf = i;
  b.wire += size;
  auto &v = loads[b.stage * G + b.src][b.plane];
  v.wire += size;
  v.packets++;
  injection[{now() / binNs * binNs, b.stage, b.plane}] += size;
  if (full || b.src == 0)
    nicTime << roundId << ',' << stageName[b.stage] << ',' << b.src << ',' << b.dst << ','
            << b.plane << ',' << now() << ','
            << q->m_max_rate.CalculateBytesTxTime(size).GetNanoSeconds() << '\n';
}
void onRx(const CustomHeader &ch, uint32_t node, uint32_t i, uint32_t size) {
  if (ch.l3Prot == 0x11) {
    auto &b = packet(ch);
    check(node == unsigned(b.dst) && int(i) == nic[node][b.plane], "wrong rx port");
    b.rxIf = i;
  } else if (ch.l3Prot == 0xfc || ch.l3Prot == 0xfd) {
    auto &b = live.at(flow(node, (ch.sip >> 8) & 65535, ch.ack.dport));
    check(int(i) == nic[node][b.plane], "wrong ACK port");
    stage[b.stage].control += size;
  }
}
void prefix(const CustomHeader &ch, Tick bytes) {
  auto &b = packet(ch);
  if (bytes > b.progress) {
    auto delta = bytes - b.progress;
    ingress[{now() / binNs * binNs, b.stage, b.dst}] += delta;
    if (b.dst == hotRank) hot[{now() / binNs * binNs, b.stage, b.src}] += delta;
    b.progress = bytes;
  }
  if (chunkVisible && bytes < b.bytes) return;
  while (b.visible < int(b.ids.size()) && bytes >= recordSize[b.stage] * (b.visible + 1)) {
    int j = b.ids[b.visible++];
    b.rx = stage[b.stage].rx = now();
    trace(j, b.stage ? "C_rx" : "D_rx", b.dst, groups[j].mask);
    visible(j, b.stage);
  }
}
int route(uint32_t node, const CustomHeader &ch, const vector<int> &hops) {
  auto &b = packet(ch);
  check(!hops.empty(), "unreachable");
  int i = hops.front();
  if (hops.size() > 1) {
    int bucket =
        dip ? b.dst % leafRanks
            : int(mix(seed + ((b.src * G + b.dst) * 2 + b.stage) * P + b.plane) % hops.size());
    int target = bucket % int(hops.size());
    auto it =
        find_if(hops.begin(), hops.end(), [&](int j) { return ports[node][j].spine == target; });
    check(it != hops.end() && (b.spine < 0 || b.spine == target), "spine mismatch");
    i = *it;
    b.spine = target;
  }
  check(ports[node][i].plane == b.plane, "plane crossing");
  b.hops++;
  return i;
}
void queueEvent(uint32_t node, int i, uint32_t bytes, int src, bool ce) {
  auto &port = ports[node][i];
  auto &q = qstats[{now() / binNs * binNs, node, i}];
  if (src >= 0) {
    q.in += bytes;
    port.depth += bytes;
    q.peak = max(q.peak, port.depth);
    q.sources.insert(src);
  } else {
    check(port.depth >= bytes, "queue underflow");
    port.depth -= bytes;
    q.out += bytes;
    q.ce += ce;
    Tick remaining = (Tick(bytes) * 8000000000ULL + port.rate / 2) / port.rate;
    for (Tick t = now(); remaining;) {
      auto length = min(remaining, binNs - t % binNs);
      qstats[{t / binNs * binNs, node, i}].busy += length;
      t += length;
      remaining -= length;
    }
  }
}
TokenNetworkHooks hooks = {device, onTx, onRx, prefix, route, queueEvent};
void noop() {}
void submit(Block b) {
  const int a = b.src, d = b.dst;
  int sport = ++sports[a * G + d];
  check(sport < 65000 && a / H != d / H, "sport overflow or local QP");
  b.sport = sport;
  b.bytes = recordSize[b.stage] * b.ids.size();
  b.post = now();
  stage[b.stage].bytes += b.bytes;
  auto &v = loads[b.stage * G + a][b.plane];
  v.bytes += b.bytes;
  v.blocks++;
  auto key = flow(a, d, sport);
  check(live.emplace(key, move(b)).second, "active sport");
  peakLive = max(peakLive, int(live.size()));
  auto &x = live.at(key);
  n.Get(a)->GetObject<RdmaDriver>()->AddQueuePair(
      a, d, key, x.bytes, 3, serverAddress[a], serverAddress[d], sport, 100 + x.plane,
      has_win ? (global_t ? maxBdp : pairBdp.at(n.Get(a)).at(n.Get(d))) : 0,
      global_t ? maxRtt : pairRtt.at(a).at(d), MakeCallback(&noop), MakeCallback(&noop));
}
void sent(FILE *, Ptr<RdmaQueuePair> q) {
  auto &b = live.at(flow(q->m_src, q->m_dest, q->sport));
  b.last = stage[b.stage].last = now();
  auto &r = ranks[b.src];
  check(r.active > 0 && r.locked.erase(b.dst * P + b.plane) == 1, "unbalanced credit");
  --r.active;
  pump(b.src);
}
void ack(FILE *f, Ptr<RdmaQueuePair> q) {
  auto key = flow(q->m_src, q->m_dest, q->sport);
  auto &b = live.at(key);
  check(b.visible == int(b.ids.size()) && b.ready <= b.post && b.post <= b.first &&
            b.first <= b.last && b.last <= b.rx && b.rx <= now() && b.hops > 0 && b.txIf && b.rxIf,
        "attempt timing");
  stage[b.stage].ack = now();
  n.Get(b.dst)->GetObject<RdmaDriver>()->m_rdma->DeleteRxQp(q->sip.Get(), q->m_pg, q->sport);
  fprintf(f, "%x %x %d %d %lu %lu %lu\n", q->sip.Get(), q->dip.Get(), b.sport, q->dport, b.bytes,
          b.post, now() - b.post);
  chunks << roundId << ',' << stageName[b.stage] << ',' << b.src << ',' << b.dst << ','
         << modeName[b.mode] << ',' << b.seq << ',' << b.index << ",0,";
  for (size_t k = 0; k < b.ids.size(); ++k) {
    auto &t = tokens[groups[b.ids[k]].id];
    if (k) chunks << '|';
    chunks << t.idx;
  }
  chunks << ',' << b.bytes << ",0," << b.plane << ',' << b.txIf << ',' << b.ready << ',' << b.post
         << ',' << b.first << ',' << b.last << ',' << b.rx << ',' << now() << ",OK," << b.rxIf
         << ',' << b.spine << ',' << b.sport << ',' << b.wire << ',' << b.hops << '\n';
  live.erase(key);
  drain();
}
auto wall = chrono::steady_clock::now();
void resource(const char *what) {
  rusage u{};
  getrusage(RUSAGE_SELF, &u);
  resources << roundId << ',' << what << ',' << now() << ','
            << chrono::duration<double>(chrono::steady_clock::now() - wall).count() << ','
            << u.ru_maxrss << ',' << Simulator::GetEventCount() << ',' << peakLive << ','
            << live.size() << ',' << finals << ',' << delivered << endl;
  wall = chrono::steady_clock::now();
}
void drain() {
  if (!stage[1].done || !live.empty() || draining) return;
  draining = true;
  later(0, [] {
    for (int a = 0; a < G; ++a) {
      auto &r = ranks[a];
      auto hw = n.Get(a)->GetObject<RdmaDriver>()->m_rdma;
      check(!r.posting && !r.active && r.pending.empty() && r.compute.empty() && !r.local &&
                !r.remote && !r.remainingRemote && hw->m_qpMap.empty() && hw->m_rxQpMap.empty(),
            "unsettled rank");
    }
    for (int i = 0; i < 2; ++i) {
      auto &s = stage[i];
      stages << cfg.at("run_id") << ',' << roundId << ',' << stageName[i] << ',' << s.start << ','
             << s.first << ',' << s.last << ',' << s.rx << ',' << s.ack << ',' << s.done << ','
             << s.rank << ',' << s.bytes << ',' << s.wire << ',' << tokens.size() << ','
             << s.control << endl;
      for (int a = 0; a < G; ++a)
        for (int p = 0; p < P; ++p) {
          auto &v = loads[i * G + a][p];
          planes << roundId << ',' << stageName[i] << ',' << a << ',' << p << ',' << v.bytes << ','
                 << v.wire << ',' << v.blocks << ',' << v.packets << ',' << nic[a][p] << ','
                 << s.done - s.start << ',' << 200 / P << '\n';
        }
    }
    for (auto &kv : qstats) {
      auto &q = kv.second;
      queues << roundId << ',' << get<0>(kv.first) << ',' << get<1>(kv.first) << ','
             << get<2>(kv.first) << ',' << q.in << ',' << q.out << ',' << q.busy << ',' << q.peak
             << ',' << q.sources.size() << ',' << q.ce << '\n';
    }
    for (auto table : {&ingress, &injection, &hot}) {
      for (auto &kv : *table)
        goodput << roundId << ',' << get<0>(kv.first) << ',' << stageName[get<1>(kv.first)] << ','
                << (table == &ingress     ? "rx_rank"
                    : table == &injection ? "tx_plane"
                                          : "hot_src")
                << ',' << get<2>(kv.first) << ',' << kv.second << ',' << hotRank << '\n';
      table->clear();
    }
    qstats.clear();
    resource("drained");
    if (roundId + 1 == opt("rounds")) {
      string extra;
      check(!getline(input, extra), "extra route");
      finished = true;
      Simulator::Stop();
    } else
      beginRound();
  });
}
void beginRound() {
  ++roundId;
  stage[0] = {};
  stage[1] = {};
  stage[0].start = roundStart = now();
  tokens.clear();
  groups.clear();
  ranks.assign(G, Rank{});
  work.assign(G, 0);
  for (auto &r : ranks) r.cores.resize(nLocal + nRemote);
  loads.assign(2 * G, vector<Load>(P));
  draining = false;
  finals = delivered = peakLive = 0;
  int sources = cfg.at("profile")[0] == 'G' && cfg.at("profile") != "G3" ? 1 : G;
  for (int a = 0; a < sources; ++a) {
    vector<int> ids;
    for (int i = 0; i < B; ++i) {
      map<int, vector<pair<int, int>>> hosts;
      int id = tokens.size();
      ids.push_back(id);
      Token t{a, i, 0, {}};
      set<int> experts;
      for (int j = 0; j < K; ++j) {
        string line;
        getline(input, line);
        int r, l, src, idx, order, slot, e, x;
        unsigned long w, ready;
        check(sscanf(line.c_str(), "%d,%d,%d,%d,%d,%d,%d,%d,%lu,%lu", &r, &l, &src, &idx, &order,
                     &slot, &e, &x, &w, &ready) == 10 &&
                  r == roundId && !l && src == a && idx == i && order == i && slot == j && x == e &&
                  x >= 0 && x < G && experts.insert(x).second && w == (1ULL << j),
              "bad route");
        t.ready = ready;
        hosts[x / H].push_back({x, j});
      }
      for (auto &h : hosts) {
        bool local = h.first == a / H;
        bool direct =
            !local && (transport == "direct" || (transport == "mixed" && h.second.size() == 1));
        if (direct) {
          for (auto x : h.second) {
            t.groups.push_back(groups.size());
            groups.push_back({id, x.first, 1, {x}});
          }
        } else {
          t.groups.push_back(groups.size());
          groups.push_back({id, h.first * H + a % H, local ? 0 : 2, move(h.second)});
        }
      }
      tokens.push_back(move(t));
    }
    later(tokens[ids.front()].ready - opt("initial_ns"), [a, ids] { scan(a, ids); });
  }
  vector<int> demand(G);
  for (auto &g : groups)
    if (g.mode) ++demand[g.proxy];
  hotRank = max_element(demand.begin(), demand.end()) - demand.begin();
}
void files() {
  services.open("service.csv");
  services << "round,rank,resource,peer_or_core,start_ns,end_ns,kind,origin,token_idx\n";
  goodput.open("windows.csv");
  goodput << "round,t_ns,stage,kind,id,bytes,hot_rank\n";
  nicTime.open("injection.csv");
  nicTime << "round,stage,src,dst,plane,t_ns,duration_ns\n";
  input.open("routes.csv");
  string line;
  getline(input, line);
  stages.open("stages.csv");
  stages << "run_id,round,stage,start_ns,first_tx_ns,last_tx_ns,last_remote_rx_ns,ack_done_ns,done_"
            "ns,rank_last,unique_bytes,wire_bytes,original_tokens,ack_wire_bytes\n";
  chunks.open("chunks.csv");
  chunks << "round,stage,src,dst,mode,request_seq,chunk_index,attempt,token_ids_ref,bytes,qp_slot,"
            "plane,actual_if,ready_ns,post_ns,first_tx_ns,last_tx_ns,rx_ns,ack_ns,status,dst_if,"
            "spine,sport,wire_bytes,hops\n";
  results.open("results.csv");
  results << "round,origin,token_idx,mask,value,done_ns\n";
  events.open("token_events.csv");
  events << "round,origin,token_idx,event,t_ns,rank,mask,mode\n";
  planes.open("planes.csv");
  planes << "round,stage,src,plane,unique_bytes,wire_bytes,blocks,packets,actual_if,duration_ns,"
            "gbps\n";
  queues.open("queues.csv");
  queues << "round,t_ns,node,port,arrival_bytes,dequeue_bytes,busy_ns,peak_bytes,sources,ce\n";
  resources.open("resources.csv");
  resources << "round,event,time_ns,wall_s,rss_kib,events,peak_live,pending,completed,inputs\n";
  recovery.open("recovery.csv");
  recovery
      << "time_ns,scope,source,dip,plane,event,epoch,affected_logical_qps,outstanding,selected\n";
}
int run(const char *plan, string topo, string conf) {
  ifstream f(plan);
  string line;
  while (getline(f, line)) {
    auto pos = line.find('=');
    cfg[line.substr(0, pos)] = line.substr(pos + 1);
  }
  G = opt("world_size");
  H = opt("ranks_per_server");
  K = opt("top_k");
  B = opt("tokens_per_rank");
  P = opt("planes");
  leafRanks = opt("servers_per_leaf") * H;
  seed = opt("network_seed");
  binNs = opt("bin_ns");
  policy = cfg.at("policy");
  d1 = cfg.at("dispatch") == "D1";
  combine = cfg.at("combine");
  dip = cfg.at("routing") == "dip";
  transport = cfg.at("transport");
  chunkVisible = cfg.at("visibility") == "chunk";
  full = cfg.at("trace_level") == "full";
  cap = policy == "unlimited" ? G * B : opt("chunk_cap_tokens");
  windowSize = opt("window_per_rank");
  postNs = opt("post_ns");
  localRate = opt("local_gbps");
  localDelay = opt("local_delay_ns");
  reduceBase = opt("reduce_start_ns");
  reduceCost = opt("reduce_input_ns");
  nLocal = opt("local_cores");
  nRemote = opt("reduce_cores") - nLocal;
  recordSize[0] = opt("dispatch_bytes");
  recordSize[1] = opt("combine_bytes");
  check(ReadConf(topo, conf), "network config");
  SetConfig();
  tokenNetwork = &hooks;
  SetupNetwork(ack, sent);
  check(G == int(node_num - switch_num - nvswitch_num) && H == int(gpus_per_server) &&
            rdma_lb_experiment,
        "network mismatch");
  check((P == 1 || P == 4) && K > 0 && K <= 60 && B > 0 && binNs > 0 && postNs > 0 &&
            windowSize > 0 && cap > 0,
        "invalid plan");
  bindPorts();
  requests.resize(4 * G * G);
  sports.assign(G * G, 0);
  files();
  resource("network");
  cout << "[token-a2av] enabled schema=1 ranks=" << G << " planes=" << P << " K=" << K << " B=" << B
       << endl;
  installFaults();
  later(opt("initial_ns"), beginRound);
  Simulator::Stop(NanoSeconds(opt("watchdog_ns")));
  Simulator::Run();
  if (!finished) {
    resource("TIMEOUT");
    ofstream missing("pending.csv");
    missing << "round,origin,token_idx,received_mask,expected_mask,stage,pending_blocks,live_"
               "attempts,watchdog_ns\n";
    for (auto &t : tokens)
      if (t.mask != ((1ULL << K) - 1))
        missing << roundId << ',' << t.src << ',' << t.idx << ',' << t.mask << ','
                << ((1ULL << K) - 1) << ',' << (stage[0].done ? "C" : "D") << ','
                << ranks[t.src].pending.size() << ',' << live.size() << ',' << now() << '\n';
  }
  WriteRdmaEgress();
  for (auto file : {&events, &chunks, &stages, &results, &planes, &recovery, &resources, &services,
                    &queues, &goodput, &nicTime}) {
    file->close();
    check(!file->fail(), "output failure");
  }
  for (FILE *out : tokenFiles) check(out && fclose(out) == 0, "diagnostic output failure");
  Simulator::Destroy();
  return finished ? 0 : 2;
}
}  // namespace token
