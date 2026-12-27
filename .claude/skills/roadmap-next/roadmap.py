#!/usr/bin/env python3
"""Read and order the roadmap, a GitHub Project whose items are issues.

  roadmap.py next               the item to work on, and why the ones before it were passed over
  roadmap.py list               every open item in order, with area, status and blockers
  roadmap.py start N            set issue N to In Progress
  roadmap.py add N AREA [AFTER] put issue N on the roadmap in AREA, after issue AFTER (default: last
                                item of that area)
  roadmap.py move N AFTER       move issue N directly after issue AFTER (0: to the top)
  roadmap.py block N BY         mark issue N as blocked by issue BY

The Project needs a classic token with the scope "project", which a fine-grained token cannot replace
for a user-owned Project. It is read from the file named by GH_PROJECT_TOKEN_FILE, or by the
untracked file "token-path" beside this script, and is never printed.
"""
import json
import os
import subprocess
import sys

OWNER, REPO, PROJECT = "nberlee", "mqtt-nats-broker", 1
SKIPPED_AREAS = ("Upstream", "Later")


def token():
    path = os.environ.get("GH_PROJECT_TOKEN_FILE")
    if not path:
        pointer = os.path.join(os.path.dirname(os.path.abspath(__file__)), "token-path")
        if not os.path.exists(pointer):
            sys.exit("no Project token: set GH_PROJECT_TOKEN_FILE, or name the token's file in "
                     + pointer)
        with open(pointer) as f:
            path = f.read().strip()
    with open(os.path.expanduser(path)) as f:
        return f.read().strip()


def gql(query, project=True, **variables):
    env = dict(os.environ)
    if project:
        env["GH_TOKEN"] = token()
    p = subprocess.run(["gh", "api", "graphql", "--input", "-"], text=True, capture_output=True,
                       input=json.dumps({"query": query, "variables": variables}), env=env)
    try:
        d = json.loads(p.stdout)
    except ValueError:
        sys.exit(f"gh failed: {p.stderr.strip()[:500]}")
    if p.returncode or d.get("errors"):
        sys.exit(f"GraphQL failed: {json.dumps(d.get('errors'))[:800]} {p.stderr.strip()[:300]}")
    return d["data"]


def load():
    items, cursor = [], None
    while True:
        d = gql("""query($o:String!,$n:Int!,$c:String){user(login:$o){projectV2(number:$n){id
          fields(first:30){nodes{... on ProjectV2SingleSelectField{id name options{id name}}}}
          items(first:100,after:$c){pageInfo{hasNextPage endCursor} nodes{id
            area:fieldValueByName(name:"Area"){... on ProjectV2ItemFieldSingleSelectValue{name}}
            status:fieldValueByName(name:"Status"){... on ProjectV2ItemFieldSingleSelectValue{name}}
            type content{... on Issue{number title state repository{nameWithOwner}
              subIssues(first:100){nodes{number state}}
              blockedBy(first:50){nodes{number state}}}}}}}}}""",
                o=OWNER, n=PROJECT, c=cursor)["user"]["projectV2"]
        items += d["items"]["nodes"]
        if not d["items"]["pageInfo"]["hasNextPage"]:
            break
        cursor = d["items"]["pageInfo"]["endCursor"]
    out = []
    for i in items:
        c = i["content"]
        # An item this cannot read or name must not vanish from the order: the item after it would
        # be selected in its place.
        if i["type"] != "ISSUE" or not c or c["repository"]["nameWithOwner"] != f"{OWNER}/{REPO}":
            sys.exit(f"the roadmap holds an item that is not a readable issue of {OWNER}/{REPO}: "
                     f"type {i['type']}, {(c or {}).get('title', 'no readable content')}")
        out.append(dict(
            item=i["id"], n=c["number"], title=c["title"], state=c["state"],
            area=(i["area"] or {}).get("name", "none"),
            status=(i["status"] or {}).get("name", "none"),
            subs=[s["number"] for s in c["subIssues"]["nodes"] if s["state"] == "OPEN"],
            blocked=[b["number"] for b in c["blockedBy"]["nodes"] if b["state"] == "OPEN"]))
    fields = {f["name"]: f for f in d["fields"]["nodes"] if f}
    return d["id"], fields, out


def find(items, n):
    for i in items:
        if i["n"] == n:
            return i
    sys.exit(f"issue #{n} is not on the roadmap")


def set_field(project, fields, item, name, value):
    options = {o["name"]: o["id"] for o in fields[name]["options"]}
    if value not in options:
        sys.exit(f"{name} has no option {value!r}; it has {sorted(options)}")
    gql("""mutation($p:ID!,$i:ID!,$f:ID!,$o:String!){updateProjectV2ItemFieldValue(input:{projectId:$p,
      itemId:$i,fieldId:$f,value:{singleSelectOptionId:$o}}){projectV2Item{id}}}""",
        p=project, i=item, f=fields[name]["id"], o=options[value])


def move(project, item, after):
    gql("""mutation($p:ID!,$i:ID!,$a:ID){updateProjectV2ItemPosition(input:{projectId:$p,itemId:$i,
      afterId:$a}){clientMutationId}}""", p=project, i=item, a=after)


def issue_id(n):
    return gql("""query($o:String!,$r:String!,$n:Int!){repository(owner:$o,name:$r){issue(number:$n){id}}}""",
               project=False, o=OWNER, r=REPO, n=n)["repository"]["issue"]["id"]


def main(argv):
    if not argv or argv[0] not in ("next", "list", "start", "add", "move", "block"):
        sys.exit(__doc__)
    cmd, args = argv[0], argv[1:]
    if cmd == "block":
        gql("""mutation($i:ID!,$b:ID!){addBlockedBy(input:{issueId:$i,blockingIssueId:$b}){issue{number}}}""",
            project=False, i=issue_id(int(args[0])), b=issue_id(int(args[1])))
        return
    project, fields, items = load()
    if cmd == "list":
        for i in items:
            if i["state"] == "OPEN":
                print(f"#{i['n']:<4} {i['area']:<13} {i['status']:<12} blocked by {i['blocked'] or '-'}  {i['title']}")
    elif cmd == "next":
        for i in items:
            if i["state"] != "OPEN":
                continue
            why = (f"area {i['area']}" if i["area"] in SKIPPED_AREAS else
                   f"blocked by {i['blocked']}" if i["blocked"] else
                   f"open sub-issues {i['subs']}" if i["subs"] else "")
            if why:
                print(f"passed over #{i['n']}: {why}")
                continue
            print(f"NEXT #{i['n']} [{i['area']}, {i['status']}] {i['title']}")
            return
        print("NEXT none: no open item is unblocked")
    elif cmd == "start":
        set_field(project, fields, find(items, int(args[0]))["item"], "Status", "In Progress")
    elif cmd == "move":
        after = int(args[1])
        move(project, find(items, int(args[0]))["item"], find(items, after)["item"] if after else None)
    elif cmd == "add":
        n, area = int(args[0]), args[1]
        item = gql("""mutation($p:ID!,$c:ID!){addProjectV2ItemById(input:{projectId:$p,contentId:$c}){item{id}}}""",
                   p=project, c=issue_id(n))["addProjectV2ItemById"]["item"]["id"]
        set_field(project, fields, item, "Area", area)
        set_field(project, fields, item, "Status", "Todo")
        if len(args) > 2:
            move(project, item, find(items, int(args[2]))["item"])
        else:
            same = [i["item"] for i in items if i["area"] == area and i["item"] != item]
            if same:
                move(project, item, same[-1])


if __name__ == "__main__":
    main(sys.argv[1:])
