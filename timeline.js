// Shared by the public page and the admin monitor: where in a show's random track queue are we?
(function () {
  const SHOW_SEC = 3600;
  // The tracks of `show` in the order the server picked for this live broadcast.
  function list(show, live) {
    const tracks = (show && show.tracks) || [];
    const by = {}; tracks.forEach((t) => { by[t.id] = t; });
    const q = ((live && live.queue) || []).map((id) => by[id]).filter(Boolean);
    return q.length ? q : tracks;
  }
  // The track playing `t` seconds into the show, and how far into that track.
  function at(show, live, t) {
    const q = list(show, live);
    if (!q.length) return null;
    let acc = 0;
    for (let i = 0; i < q.length; i++) {
      const d = q[i].durationSec || 0;
      if (t < acc + d) return { idx: i, track: q[i], off: Math.max(0, t - acc) };
      acc += d;
    }
    return { idx: q.length - 1, track: q[q.length - 1], off: 0 };
  }
  // The track after queue position `idx`.
  function after(show, live, idx) {
    const q = list(show, live);
    if (!q.length) return null;
    const i = (idx + 1) % q.length;
    return { idx: i, track: q[i], off: 0 };
  }
  window.EnvoxTimeline = { SHOW_SEC, list, at, after };
})();
