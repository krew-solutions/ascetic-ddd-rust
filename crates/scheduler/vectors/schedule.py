"""The scheduler by definition (ADR-0054, K1b), to check the machine against.

Reads JSON lines on stdin, each {name, log, read_ahead, reads, script,
judging, journal}: the command log's text; how far ahead the machine read; when
the reader gave it each line (the environment's, like the script); for every
(line, attempt) the script's sent_after, answer_after (or null) and judgement,
and how long after its arrival its answer is judged (`judging`, absent for
none); and the machine's journal, an entry per line. Decides every line again
from the definitions, in log order — a line's dependencies are earlier lines,
decided before it — with no window, cells or prefixes, and compares. Exits
non-zero on the first difference.

The definitions (ADR-0054 decision 23: an answer is two facts, the system's
arrival A and the harness's judgement T = A + its judging):
- ended and decided: an end is dated at the instant of what decided it — an
  answer's arrival A, a censor's deadline, a wake's due, a failed cause's end
  no earlier than the read; an Unknown no answer decided (never sent, a poll's)
  at its deadline, no earlier than its release — never when the machine took
  it (ADR-0054 decision 23's amendment 10). `decided` is when the machine took
  it: an answer's judgement T, a censor's deadline, a skip's own instant or its
  cause's, whichever is later. What follows from an end is done no earlier
  than its `decided`.
- read: when the reader gave the line, at max(at - read_ahead, 0) or later.
- binding: a step dependency binds the latest earlier line with that step id
  whose `at` is within W behind the read cursor — the running maximum of `at`
  up to the line — or whose label is retained.
- met: a dependency awaited `sent` is met at its first attempt's sent instant,
  decided then, or at its end if it was never sent; `settled` at its end;
  `expected` at its end if it ended expected, else never — the line is skipped.
  A barrier's members are the earlier lines of its kind, scope, label and
  occurrence: met at the latest of theirs; for `expected`, failed by the
  member the machine took as failed first. A skip's cause: of the failures the
  machine took by its read, the earliest ended; else the first it took after
  it; its instant the later of its cause's end and its read (K2b-7e-6b-1b).
- ready: the latest met instant (0 with no dependency); intended:
  max(at, ready + think); released: max(intended, read); dispatched no earlier
  than the machine took every dependency met.
- deadline: a call's released plus its operation's or host call's timeout, a
  message's plus its channel's publish bound; an observation's its cause's
  intended plus its timeout.
- a captured hole takes its producer's value from the producer's expected
  answer; missing, the line is skipped at its release.
- a line released at or past its deadline ends unknown then, never sent; one
  released before it and dispatched at or past it ends unknown at its
  deadline.
- attempts: sent at dispatch + sent_after if before the deadline; answered at
  sent + answer_after if sent and by the deadline, else unknown at the
  deadline. An expected answer ends it; a polled observation's not-yet,
  not-taken or unknown answer asks the next poll on the plan's grid
  at + k * every, k at least the attempt past the release's own index
  ((released - at) // every) and the answer's own grid index, no sooner than
  the answer plus its Retry-After, ending unknown at the deadline if that is
  not before it; a not-taken answer is resent unless the operation is never
  resent, an unknown only if it is idempotent — due at the answer plus the
  longer of its Retry-After and the profile's resend floor, if that is before
  the deadline by more than J, else it ends there, unexpected or unknown
  (ADR-0054 decision 15); any other ends it. A due is dispatched at the later
  of it and the answer's judgement, where it is checked again — a poll before
  the deadline, a resend before it by more than J —, else the step ends: a
  poll unknown at the deadline, a resend as it would have, at its due.
- critical: the dependency whose met instant is the latest; compared only when
  one alone attains it, and not for a skipped line.
"""

import json
import sys


def key(step):
    s = step["subject"]
    return (s["kind"], s["scope"], int(s["index"]), step["label"], step["n"])


def holes(step):
    out = []

    def value(v):
        if isinstance(v, dict) and "hole" in v:
            out.append(v["hole"])

    def payload(p):
        if p is not None:
            out.extend(s["hole"] for s in p["holes"])

    def rest(r):
        for v in r["path"]:
            value(v)
        for f in r["query"] + r["headers"]:
            value(f["value"])
        payload(r["body"])

    a = step["action"]
    if "rest" in a:
        rest(a["rest"])
    if "bus" in a:
        value(a["bus"]["key"])
        for f in a["bus"]["headers"]:
            value(f["value"])
        payload(a["bus"]["payload"])
    if "observe" in a:
        o = a["observe"]
        if "rest" in o["probe"]:
            rest(o["probe"]["rest"]["call"])
        else:
            value(o["probe"]["bus"]["key"])
        for p in o["until"]:
            t = p["test"]
            for k in ("equals", "contains"):
                if k in t:
                    value(t[k])
    if "host" in a:
        payload(a["host"]["args"])
    return out


COVERED = ("binding_at_release_differs", "capture_after_its_producer_left", "barrier_members_out_of_order",
           "conditional", "answer_after_deadline", "same_instant", "think", "read_after_intended",
           "released_past_deadline", "member_failed_past_the_prefix", "resend_by_retry_after",
           "resend_by_floor", "resend_past_deadline", "poll_unknown_repolled")
# What judging delays reach, counted only over runs that judge (decision 23).
# Each of amendment 10's four datings strictly — where the instant taken and
# the instant that decided differ: a first dispatch past its deadline, a poll's
# point before it judged past it, a resend's due passed by its judgement, a
# missing capture dispatched past its release.
JUDGED = ("dispatched_at_judgement", "resent_at_judgement", "polled_at_judgement", "skipped_between",
          "judged_past_its_deadline", "dispatched_past_its_deadline", "polled_past_its_deadline",
          "fallback_past_its_due", "missing_past_its_release")


def schedule(text, read_ahead, reads, script, seen, judging=None):
    judging = judging or {}
    lines = text.split("\n")[:-1]
    header = json.loads(lines[0])["header"]
    steps = [json.loads(line)["step"] for line in lines[1:-1]]
    w, retained = int(header["window"]), header["retained"]
    ops = {o["name"]: o for o in header["operations"]}
    channels = {c["name"]: c for c in header["channels"]}
    calls = {c["name"]: c for c in header["calls"]}
    floor, jitter = int(header["profile"]["resend"]), int(header["profile"]["jitter"])
    done = {}
    for i, r in enumerate(steps):
        line, at = i + 2, int(r["at"])
        cursor = max(int(e["at"]) for e in steps[: i + 1])
        read = int(reads[str(line)])
        if read < max(at - read_ahead, 0):
            raise SystemExit(f"line {line}: read at {read}, before it may be")

        def bound(step_id):
            for j in range(i - 1, -1, -1):
                e = steps[j]
                if e["step"] == step_id:
                    if e["step"]["label"] in retained or cursor - int(e["at"]) <= w:
                        return j + 2
                    return None
            return None

        def met(dep, on):
            # Whether it met `on`, when, and when the machine took it.
            d = done[dep]
            if on == "sent":
                if d["sent"] is not None:
                    return ("yes", d["sent"], d["sent"])
                return ("yes", d["ended"], d["decided"])
            if on == "settled":
                return ("yes", d["ended"], d["decided"])
            kind = "yes" if d["end"] == "expected" else "never"
            return (kind, d["ended"], d["decided"])

        # Each failure: why, when its cause ended, when the machine took it, its
        # place among the dependencies.
        times, decideds, fails, bound_lines = [], [], [], []
        for place, dep in enumerate(r["after"]):
            if "step" in dep:
                b = bound(dep["step"]["step"])
                bound_lines.append(b)
                kind, t, k = met(b, dep["step"]["on"])
                if kind == "yes":
                    times.append((t, ("step", b)))
                    decideds.append(k)
                else:
                    fails.append((("dependency", b), t, k, place))
            else:
                e = dep["each"]
                members = [
                    j + 2 for j in range(i)
                    if (steps[j]["step"]["subject"]["kind"], steps[j]["step"]["subject"]["scope"],
                        steps[j]["step"]["label"], steps[j]["step"]["n"]) == (e["kind"], e["scope"], e["label"], e["n"])
                ]
                failed = [m for m in members if met(m, e["on"])[0] == "never"]
                if failed:
                    # The member the machine took as failed first, the
                    # earliest ended then the lowest on a tie.
                    first = min(failed, key=lambda m: (done[m]["decided"], done[m]["ended"], m))
                    # A member before the failed one still running when it
                    # failed: the holder fails all the same.
                    if any(done[m]["ended"] > done[first]["ended"] for m in members if m < first) or first != failed[0]:
                        seen["member_failed_past_the_prefix"] += 1
                    fails.append((("member", first), done[first]["ended"], done[first]["decided"], place))
                else:
                    for m in members:
                        _, t, k = met(m, e["on"])
                        times.append((t, ("member", m)))
                        decideds.append(k)
        ready = max((t for t, _ in times), default=0)
        latest = [c for t, c in times if t == ready]
        critical = latest[0] if len(latest) == 1 else "tie"
        if fails:
            # Of the failures the machine took by its read, the earliest ended,
            # the first listed on a tie; none, the first it took after it.
            by_read = [f for f in fails if f[2] <= read]
            if by_read:
                skip = min(by_read, key=lambda f: (f[1], f[3]))
            else:
                skip = min(fails, key=lambda f: (f[2], f[1], f[3]))
            t = max(skip[1], read)
            if skip[1] < read < skip[2]:
                seen["skipped_between"] += 1
            done[line] = dict(end=("skipped", skip[0]), read=read, intended=t, released=t, sent=None,
                              dispatched=None, ended=t, decided=max(skip[2], read), attempts=0,
                              bound=bound_lines, critical=critical, ready=ready if times else 0,
                              captures=[])
            continue
        intended = max(at, ready + int(r["think"]))
        released = max(intended, read)
        # Released by its dependencies' arrivals, dispatched once the machine
        # took them (decision 23's amendment 1).
        dispatch = max([released] + decideds)
        if dispatch > released:
            seen["dispatched_at_judgement"] += 1
        # What the corpus reaches, counted (ADR-0054 K1-6).
        if int(r["think"]) > 0:
            seen["think"] += 1
        if read > intended:
            seen["read_after_intended"] += 1
        # The cursor when the line is released: every line read by then.
        reached = max(int(e["at"]) for j, e in enumerate(steps) if int(reads[str(j + 2)]) <= released)
        for dep in r["after"]:
            if "step" in dep:
                b = bound(dep["step"]["step"])
                d = steps[b - 2]
                if d["step"]["label"] not in retained and reached - int(d["at"]) > w:
                    seen["binding_at_release_differs"] += 1
                if dep["step"]["on"] in ("sent", "settled") and (
                        done[b]["end"] == "unknown" or isinstance(done[b]["end"], tuple)):
                    seen["conditional"] += 1
            else:
                e = dep["each"]
                ends = [done[j + 2]["ended"] for j in range(i)
                        if (steps[j]["step"]["subject"]["kind"], steps[j]["step"]["subject"]["scope"],
                            steps[j]["step"]["label"], steps[j]["step"]["n"]) == (e["kind"], e["scope"], e["label"], e["n"])]
                if ends != sorted(ends):
                    seen["barrier_members_out_of_order"] += 1
        a = r["action"]
        poll = "observe" in a and "rest" in a["observe"]["probe"]
        if "rest" in a:
            deadline, safety = released + int(ops[a["rest"]["op"]]["timeout"]), ops[a["rest"]["op"]]["safety"]
        elif "bus" in a:
            # One attempt, never resent (ADR-0054 decision 25).
            deadline, safety = released + int(channels[a["bus"]["channel"]]["publish"]), "never"
        elif "host" in a:
            deadline, safety = released + int(calls[a["host"]["op"]]["timeout"]), calls[a["host"]["op"]]["safety"]
        else:
            o = a["observe"]
            cause = line if o["cause"] == r["step"] else bound(o["cause"])
            start = intended if cause == line else done[cause]["intended"]
            deadline, safety = start + int(o["timeout"]), "never"
        entry = dict(read=read, intended=intended, released=released, sent=None, dispatched=None,
                     attempts=0, bound=bound_lines, critical=critical if times else None,
                     ready=ready if times else 0, captures=[])
        # Captured holes take their producers' values.
        missing = None
        for h in holes(r):
            if "captured" in h:
                c = h["captured"]
                producer = bound(c["from"])
                p = steps[producer - 2]
                if p["step"]["label"] not in retained and reached - int(p["at"]) > w:
                    seen["capture_after_its_producer_left"] += 1
                have = [x for x in done.get(producer, {}).get("captures", [])
                        if x["subject"] == c["subject"] and x["slot"] == c["slot"]]
                if not have and missing is None:
                    missing = producer
        if missing is not None:
            if dispatch > released:
                seen["missing_past_its_release"] += 1
            done[line] = dict(entry, end=("skipped", ("missing_capture", missing)), ended=released,
                              decided=dispatch)
            continue
        if released >= deadline:
            # Its window closed before it could start: unknown, never sent.
            seen["released_past_deadline"] += 1
            done[line] = dict(entry, end="unknown", ended=released, decided=released)
            continue
        if dispatch >= deadline:
            # Released in time, its window closed before the machine took it:
            # unknown at its deadline, never sent.
            if dispatch > deadline:
                seen["dispatched_past_its_deadline"] += 1
            done[line] = dict(entry, end="unknown", ended=deadline, decided=dispatch)
            continue
        t, attempt, end = dispatch, 1, None
        while end is None:
            entry["attempts"] = attempt
            if entry["dispatched"] is None:
                entry["dispatched"] = t
            s = script[f"{line}/{attempt}"]
            sent = t + s["sent_after"]
            if sent < deadline and entry["sent"] is None:
                entry["sent"] = sent
            # An attempt whose bytes never left is answered by nobody.
            answered = None if s["answer_after"] is None or sent >= deadline else sent + s["answer_after"]
            if answered is None or answered > deadline:
                # The censor at the deadline: taken then.
                judgement, at_, judged = "unknown", deadline, deadline
                seen["answer_after_deadline"] += 1
            else:
                # Arrived at A, judged at T (decision 23).
                judgement, at_ = s["judgement"], answered
                judged = answered + int(judging.get(f"{line}/{attempt}", 0))
                if judged > deadline:
                    seen["judged_past_its_deadline"] += 1
            # What the answer asked to wait, if one came by the deadline.
            after = s.get("after") if answered is not None and answered <= deadline else None
            if judgement == "expected":
                end, ended, decided = "expected", at_, judged
                entry["captures"] = s.get("captures", [])
            elif judgement in ("unexpected", "not_taken", "unknown") and poll:
                every = max(int(a["observe"]["probe"]["rest"]["every"]), 1)
                k = max(-(-(at_ - at) // every), (released - at) // every + attempt)
                nxt = max(at + k * every, at_ + (after or 0))
                if judgement == "unknown" and at_ < deadline:
                    seen["poll_unknown_repolled"] += 1
                if nxt >= deadline:
                    end, ended, decided = "unknown", deadline, max(deadline, judged)
                elif max(nxt, judged) >= deadline:
                    # Its point before the deadline, the judgement at or past
                    # it: unknown at the deadline, an observation unsatisfied.
                    if judged > deadline:
                        seen["polled_past_its_deadline"] += 1
                    end, ended, decided = "unknown", deadline, judged
                else:
                    if judged > nxt:
                        seen["polled_at_judgement"] += 1
                    t, attempt = max(nxt, judged), attempt + 1
            elif (judgement == "not_taken" and safety != "never") or (judgement == "unknown" and safety == "idempotent"):
                resend = at_ + max(after or 0, floor)
                fallback = "unexpected" if judgement == "not_taken" else "unknown"
                if resend + jitter < deadline:
                    seen["resend_by_retry_after" if (after or 0) > floor else "resend_by_floor"] += 1
                    taken = max(resend, judged)
                    if taken + jitter >= deadline:
                        # Licensed at its arrival, taken too late at its
                        # judgement: it ends as the resend would have, at the
                        # due the plan's own clock had it leave.
                        if taken > resend:
                            seen["fallback_past_its_due"] += 1
                        end, ended, decided = fallback, resend, taken
                    else:
                        if judged > resend:
                            seen["resent_at_judgement"] += 1
                        t, attempt = taken, attempt + 1
                else:
                    seen["resend_past_deadline"] += 1
                    end, ended, decided = fallback, at_, judged
            elif judgement in ("unexpected", "not_taken"):
                end, ended, decided = "unexpected", at_, judged
            else:
                end, ended, decided = "unknown", at_, judged
        done[line] = dict(entry, end=end, ended=ended, decided=decided)
    instants = [d["dispatched"] for d in done.values() if d["dispatched"] is not None]
    if len(instants) != len(set(instants)):
        seen["same_instant"] += 1
    return done


def compare(name, done, journal):
    for e in journal:
        mine = done[e["line"]]
        for f in ("end", "read", "intended", "released", "dispatched", "sent", "ended", "attempts", "bound"):
            theirs = e[f]
            ours = mine[f]
            if f == "end" and isinstance(ours, tuple):
                ours = [ours[0], [ours[1][0], ours[1][1]]]
            if ours != theirs:
                raise SystemExit(f"{name} line {e['line']}: {f} {ours} by definition, {theirs} by the machine")
        skipped = isinstance(mine["end"], tuple)
        if not skipped and mine["critical"] not in ("tie", None) and e["critical"] != [mine["critical"][0], mine["critical"][1]]:
            raise SystemExit(f"{name} line {e['line']}: critical {mine['critical']} by definition, {e['critical']} by the machine")


def main():
    count, judged = 0, 0
    seen = {k: 0 for k in COVERED + JUDGED}
    for entry in sys.stdin:
        entry = json.loads(entry)
        done = schedule(entry["log"], entry["read_ahead"], entry["reads"], entry["script"], seen,
                        entry.get("judging"))
        compare(entry["name"], done, entry["journal"])
        count += 1
        judged += 1 if entry.get("judging") else 0
    if count == 0:
        raise SystemExit("nothing on stdin")
    # What each kind of run must reach, of the runs fed: those judged at once
    # (K1b's differential) and those judged after they arrive (K2b-7e-6b-4's).
    wanted = (COVERED if count > judged else ()) + (JUDGED if judged else ())
    missed = [k for k in wanted if seen[k] == 0]
    if missed:
        raise SystemExit(f"the corpus does not reach {missed}: the differential does not execute them")
    print(f"{count} runs agree, {judged} of them judging; reached {seen}")


if __name__ == "__main__":
    main()
