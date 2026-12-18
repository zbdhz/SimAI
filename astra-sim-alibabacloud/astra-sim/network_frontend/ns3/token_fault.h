// Control-plane isolation only. A posted attempt retains its NIC, including
// all its remaining data, ACK and credit events, until the normal drain.
struct Incident {
  string scope;
  int src = -1, dst = -1, plane = -1, epoch = -1;
  enum Status { HEALTHY, ISOLATED, PROBING, REBUILDING } state = HEALTHY;
  bool redirected = false, reused = false;
  bool match(int a, int b, int p) const {
    return (src < 0 || src == a) && (dst < 0 || dst == b) && (plane < 0 || plane == p);
  }
  int affected() const {
    int count = 0;
    for (int a = 0; a < G; ++a)
      for (int b = 0; b < G; ++b)
        if (a / H != b / H && match(a, b, plane)) count += plane < 0 ? P : 1;
    return count;
  }
  void record(const string &what, int outstanding = 0, int selected = -1) const {
    recovery << now() << ',' << scope << ',' << src << ',' << dst << ',' << plane << ',' << what
             << ',' << epoch << ',' << affected() << ',' << outstanding << ',' << selected << endl;
  }
};
vector<Incident> incidents;

bool healthy(int a, int b, int p) {
  for (auto &f : incidents)
    if (f.state != Incident::HEALTHY && f.match(a, b, p)) return false;
  return true;
}
void transition(Incident notice, const string &what) {
  auto &f = incidents.at(0);
  if (what == "failure" || what == "repair") {
    notice.record(what);
    return;
  }
  if (notice.epoch <= f.epoch) {
    notice.record("ignored");
    return;
  }
  if (what == "isolate") {
    f = notice;
    f.state = Incident::ISOLATED;
  } else {
    check(f.scope == notice.scope && f.src == notice.src && f.dst == notice.dst &&
              f.plane == notice.plane,
          "fault range");
    if (what == "probe" && f.state == Incident::ISOLATED)
      f.state = Incident::PROBING;
    else if (what == "rebuild" && f.state == Incident::PROBING)
      f.state = Incident::REBUILDING;
    else if (what == "healthy" && f.state == Incident::REBUILDING)
      f.state = Incident::HEALTHY;
    else
      throw runtime_error("invalid fault transition");
    f.epoch = notice.epoch;
  }
  int outstanding = 0;
  for (auto &it : live) {
    auto &b = it.second;
    if (f.match(b.src, b.dst, b.plane)) ++outstanding;
  }
  f.record(what, outstanding);
  if (!ranks.empty())
    for (int a = 0; a < G; ++a) pump(a);
}
void installFaults() {
  ifstream file("faults.csv");
  string line;
  getline(file, line);
  while (getline(file, line)) {
    replace(line.begin(), line.end(), ',', ' ');
    istringstream row(line);
    Incident f;
    Tick t;
    string what;
    check(bool(row >> t >> f.scope >> f.src >> f.dst >> f.plane >> what >> f.epoch) &&
              f.plane < P && f.src < G && f.dst < G,
          "fault input");
    if (incidents.empty()) incidents.emplace_back();
    // Install before round events so an update wins a same-tick post.
    later(t, [f, what] { transition(f, what); });
  }
}
