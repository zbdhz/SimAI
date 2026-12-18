// Included in namespace token. No access to future packet arrival times.
int postNs, localRate, localDelay, reduceBase, reduceCost, nLocal, nRemote;
int planeFor(const Block &b, const Request &req) {
  int seq = req.seq + (req.round != roundId);
  int idx = req.round == roundId ? req.index : 0;
  unsigned fixed = mix(seed + (b.src * G + b.dst) * 2 + b.stage);
  if (!incidents.empty()) {
    int active[4], size = 0;
    for (int i = 0; i < P; ++i)
      if (healthy(b.src, b.dst, i)) active[size++] = i;
    return size ? active[(idx + seq) % size] : -1;
  }
  if (policy == "M2") return idx % P;
  if (policy == "M3" || policy == "MF") return (idx + seq) % P;
  if (policy == "pair_rr") return seq % P;
  if (policy == "chunk_hash") return mix(fixed + idx) % P;
  return fixed % P;
}
Request &request(const Block &b) {
  return requests[((b.stage * G + b.src) * G + b.dst) * 2 + b.mode - 1];
}
// Commit the choice at the end of the WQE service, so waiting work never
// consumes a request number. Per-pair FIFO prevents bypass on a busy slot.
int eligible(int a) {
  auto &r = ranks[a];
  set<int> seen;
  for (int i = 0; i < int(r.pending.size()); ++i) {
    auto &b = r.pending[i];
    if (!seen.insert(b.dst * 3 + b.mode).second) continue;
    int p = planeFor(b, request(b));
    if (p >= 0 && !r.locked.count(b.dst * P + p)) return i;
  }
  return -1;
}
void pump(int a) {
  auto &r = ranks[a];
  if (r.posting || r.active >= windowSize || r.pending.empty() || eligible(a) < 0) return;
  r.posting = true;
  later(postNs, [a] {
    auto &r = ranks[a];
    r.posting = false;
    int i = eligible(a);
    if (i < 0) return;
    Block b = move(r.pending[i]);
    r.pending.erase(r.pending.begin() + i);
    if (b.stage == 1) {
      for (auto it = r.pending.begin(); it != r.pending.end() && int(b.ids.size()) < cap;) {
        if (it->dst == b.dst && it->mode == b.mode) {
          b.ids.push_back(it->ids.front());
          b.ready = max(b.ready, it->ready);
          it = r.pending.erase(it);
        } else
          ++it;
      }
    }
    auto &req = request(b);
    b.plane = planeFor(b, req);
    if (req.round != roundId) {
      req.round = roundId;
      ++req.seq;
      req.index = 0;
    }
    b.seq = req.seq;
    b.index = req.index++;
    check(healthy(b.src, b.dst, b.plane), "post after isolation");
    for (auto &f : incidents) {
      if (f.epoch < 0 || !f.match(b.src, b.dst, f.plane)) continue;
      if (!f.redirected && f.state != Incident::HEALTHY &&
          f.match(b.src, b.dst, (b.seq + b.index) % P)) {
        f.redirected = true;
        f.record("redirect", 0, b.plane);
      }
      if (!f.reused && f.state == Incident::HEALTHY && f.match(b.src, b.dst, b.plane)) {
        f.reused = true;
        f.record("reuse", 0, b.plane);
      }
    }
    r.locked.insert(b.dst * P + b.plane);
    r.active++;
    submit(move(b));
    pump(a);
  });
}
void enqueue(Block b) {
  int a = b.src;
  b.ready = now();
  ranks[a].pending.push_back(move(b));
  pump(a);
}
template <class F>
void local(int src, int dst, Tick bytes, F done) {
  if (src == dst) {
    done();
    return;
  }
  check(src / H == dst / H, "nonlocal copy");
  Tick start = max({now(), ranks[src].tx, ranks[dst].rx});
  Tick end = start + (8 * bytes + localRate - 1) / localRate;
  ranks[src].tx = ranks[dst].rx = end;
  if (full || src == 0)
    services << roundId << ',' << src << ",local," << dst << ',' << start << ',' << end << ','
             << (stage[0].done ? "C" : "D") << ",-1,-1\n";
  later(end - now() + localDelay, done);
}
void compute(int);
void finish(int id) {
  auto &t = tokens[id];
  results << roundId << ',' << t.src << ',' << t.idx << ',' << t.mask << ',' << t.value << ','
          << now() << '\n';
  trace(t.groups.front(), "final", t.src, t.mask);
  if (++finals == int(tokens.size())) {
    stage[1].done = now();
    stage[1].rank = t.src;
    drain();
  }
}
void accept(int j) {
  auto &g = groups[j];
  auto &t = tokens[g.id];
  check(!(t.mask & g.mask), "duplicate result");
  t.mask |= g.mask;
  t.value += g.value;
  trace(j, "merge", t.src, g.mask);
  if (t.mask == ((1ULL << K) - 1)) {
    t.finalReady = now();
    ranks[t.src].compute.push_back(-1 - g.id);
    compute(t.src);
  }
}
bool remote(int j) { return j >= 0 && groups[j].mode; }
void reduce(int a) {
  auto &r = ranks[a];
  r.scheduled = false;
  // Ready timestamps include the last local transfer. Use original token
  // identity to break ties without consulting any future callback.
  auto order = [](int j) {
    return j >= 0 ? make_pair(groups[j].ready, groups[j].id)
                  : make_pair(tokens[-1 - j].finalReady, -1 - j);
  };
  if (combine == "C1")
    stable_sort(r.compute.begin(), r.compute.end(), [&](int x, int y) {
      if (remote(x) != remote(y)) return remote(x);
      return order(x) < order(y);
    });
  while (!r.compute.empty()) {
    auto best = r.compute.end();
    bool split = combine == "C0";
    for (auto it = r.compute.begin(); it != r.compute.end(); ++it) {
      bool cross = remote(*it);
      if ((split && (cross ? r.remote >= nRemote : r.local >= nLocal)) ||
          (!split && r.local + r.remote >= nLocal + nRemote) ||
          (combine == "strict" && !cross && r.remainingRemote))
        continue;
      best = it;
      break;
    }
    if (best == r.compute.end()) break;
    int j = *best;
    r.compute.erase(best);
    ++(remote(j) ? r.remote : r.local);
    auto &g = groups[j >= 0 ? j : tokens[-1 - j].groups.front()];
    int count = j < 0 ? tokens[-1 - j].groups.size() : g.slots.size();
    trace(j >= 0 ? j : tokens[-1 - j].groups.front(), j < 0 ? "final_start" : "reduce", a,
          j < 0 ? tokens[-1 - j].mask : g.mask);
    int core = split && remote(j) ? nLocal : 0;
    while (r.cores.at(core)) ++core;
    r.cores[core] = true;
    Tick duration = reduceBase + reduceCost * count;
    if (full || a == 0) {
      auto &t = tokens[g.id];
      services << roundId << ',' << a << ",AIV," << core << ',' << now() << ',' << now() + duration
               << ','
               << (j < 0       ? "final"
                   : remote(j) ? "remote"
                               : "local")
               << ',' << t.src << ',' << t.idx << '\n';
    }
    later(duration, [j, a, core] {
      ranks[a].cores[core] = false;
      auto &r = ranks[a];
      --(remote(j) ? r.remote : r.local);
      if (j < 0)
        finish(-1 - j);
      else if (remote(j)) {
        --r.remainingRemote;
        auto &g = groups[j];
        trace(j, "flag", a, g.mask);
        enqueue({a, tokens[g.id].src, 1, g.mode, {j}});
      } else {
        trace(j, "local_done", a, groups[j].mask);
        accept(j);
      }
      compute(a);
    });
  }
}
void compute(int a) {
  auto &r = ranks[a];
  if (!r.scheduled && !r.compute.empty()) {
    r.scheduled = true;
    later(0, [a] { reduce(a); });
  }
}
void combineStart() {
  stage[1].start = now();
  for (int j = 0; j < int(groups.size()); ++j) {
    auto &g = groups[j];
    if (g.mode) ranks[g.proxy].remainingRemote++;
    for (auto slot : g.slots) {
      int x = slot.first, bit = slot.second;
      check(g.inputs & (1ULL << bit), "missing FFN input");
      local(x, g.proxy, recordSize[1], [j, bit, x] {
        auto &g = groups[j];
        auto &t = tokens[g.id];
        uint64_t mask = 1ULL << bit;
        check(!(g.mask & mask), "duplicate contribution");
        g.mask |= mask;
        g.value += mask * (cfg["profile"][0] == 'G' ? 1 : 1 + (x + t.src + t.idx + roundId) % 7);
        trace(j, "partial", g.proxy, mask);
        if (g.mask == g.inputs) {
          g.ready = now();
          ranks[g.proxy].compute.push_back(j);
          compute(g.proxy);
        }
      });
    }
  }
}
vector<int> work;
void visible(int j, int s) {
  if (s) {
    accept(j);
    return;
  }
  auto &g = groups[j];
  for (auto slot : g.slots) {
    int x = slot.first, bit = slot.second;
    local(g.proxy, x, recordSize[0], [j, x, bit] {
      auto &g = groups[j];
      Tick mask = 1ULL << bit;
      check(!(g.inputs & mask), "duplicate expert input");
      g.inputs |= mask;
      trace(j, "input", x, mask);
      work[x]++;
      if (++delivered == int(tokens.size()) * K) {
        stage[0].done = now();
        stage[0].rank = x;
        // One expert per rank. Batch service ends at the slowest rank.
        Tick last = 0;
        for (int a = 0; a < G; ++a)
          if (work[a]) {
            Tick cost = opt("ffn_start_ns") + work[a] * opt("ffn_slot_ns") +
                        (a == opt("delayed_rank") ? opt("delay_ns") : 0);
            last = max(last, cost);
          }
        later(last, combineStart);
      }
    });
  }
}
void scan(int a, vector<int> ids) {
  int servers = G / H, channels = opt("scan_channels");
  auto distance = [&](int j) { return (groups[j].proxy / H + servers - a / H) % servers; };
  auto first = [&](int id) {
    int d = servers;
    for (int j : tokens[id].groups)
      if (groups[j].mode) d = min(d, distance(j));
    return d;
  };
  bool sortInput = d1 && policy != "no_sort";
  if (sortInput)
    stable_sort(ids.begin(), ids.end(), [&](int x, int y) { return first(x) < first(y); });
  Tick setup = sortInput ? ids.size() * opt("reorder_ns") : 0;
  map<pair<int, int>, vector<pair<int, int>>> lists;
  for (int i = 0; i < int(ids.size()); ++i)
    for (int j : tokens[ids[i]].groups) {
      auto &g = groups[j];
      if (!g.mode)
        later(setup, [j] { visible(j, 0); });
      else
        lists[{g.proxy, g.mode}].push_back({i, j});
    }
  vector<deque<Block>> destinations;
  for (auto &entry : lists) {
    destinations.emplace_back();
    auto &q = destinations.back();
    int prev = -2;
    for (auto item : entry.second) {
      if (q.empty() || int(q.back().ids.size()) >= cap || (!d1 && item.first != prev + 1))
        q.push_back({a, entry.first.first, 0, entry.first.second, {}});
      prev = item.first;
      q.back().ids.push_back(item.second);
    }
  }
  if (d1 && policy != "no_shift")
    stable_sort(destinations.begin(), destinations.end(),
                [&](const deque<Block> &x, const deque<Block> &y) {
                  return distance(x.front().ids[0]) < distance(y.front().ids[0]);
                });
  else {
    mt19937 gen(mix(seed + a + roundId * G));
    shuffle(destinations.begin(), destinations.end(), gen);
  }
  vector<Tick> clocks(channels, setup);
  vector<Block> ready;
  int left = destinations.size(), scanNs = opt("scan_ns"), gather = opt("gather_ns");
  // One bitmap pass per destination, then one block per visit in D1.
  for (int pass = 0; left; ++pass)
    for (size_t i = 0; i < destinations.size(); ++i) {
      auto &q = destinations[i];
      if (q.empty()) continue;
      auto &clock = clocks[i % channels];
      if (!pass) clock += scanNs * ids.size();
      do {
        Block b = move(q.front());
        q.pop_front();
        if (d1) clock += gather * b.ids.size();
        b.ready = clock;
        ready.push_back(move(b));
      } while (!d1 && !q.empty());
      if (q.empty()) --left;
    }
  stable_sort(ready.begin(), ready.end(),
              [](const Block &x, const Block &y) { return x.ready < y.ready; });
  for (auto &b : ready) later(b.ready, [b] { enqueue(b); });
}
