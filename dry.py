import threading
import time
TEXT = """distributed systems are fun
map reduce is a programming model
dryad generalizes map reduce into a dag
fun fun fun distributed computing
"""
def vertext_read(_inputs):
    print("[Vertext read] loading input as a table of lines")
    return TEXT.strip().split("\n")


def vertex_split(inputs):
    lines = inputs["read"]
    print("[Vertex split]b splitting every line into words")
    words = []
    for line in lines:
        words.extend(line.split())
    return words

def vertex_groups(inputs):
    words = inputs["split"]
    print("[Vertext groups] groupping words into buckets")
    time.sleep(0.2)
    groups = {}
    for w in words:
        groups.setdefault(w,[]).append(w) 
    return groups

def vertex_count(inputs):
    groups = inputs["groups"]
    print("[Vertex count] counting words")
    return {word:len(bucket) for word,bucket in groups.items()}

def vertex_sort(inputs):
    counts = inputs["count"]
    print("[Vertex sort] sorting counts")
    return sorted(counts.items() , key = lambda kv: -kv[1])

def vertex_word_lengths(inputs):
    words = inputs["split"]
    print("[VERTEX word_lengths] computing average word length (parallel branch)")
    time.sleep(0.2)
    return sum(len(w) for w in words) / len(words)

DAG = {
    "read": {"deps": [], "fn":vertext_read},
    "split": {"deps" :["read"], "fn":vertex_split},
    "groups": {"deps" :["split"], "fn":vertex_groups},
    "count": {"deps" :["groups"], "fn":vertex_count},
    "sort": {"deps" :["count"], "fn":vertex_sort},
}

def run_dag(dag):
    results = {}
    lock = threading.Lock()
    threads = {}

    def worker(name, node):
        for dep in node["deps"]:
            threads[dep].join()
        with lock:
            inputs = {dep: results[dep] for dep in node["deps"]}
        start = time.time()
        results[name] = node["fn"](inputs)
        print(f"[JOB MANAGER] vertex '{name}' finished in "
              f"{time.time() - start:.3f}s")

    for name, node in dag.items():
        t = threading.Thread(target=worker, args=(name, node))
        threads[name] = t

    print("[JOB MANAGER] starting all vertices "
          "(each waits for its own dependencies)")
    for t in threads.values():
        t.start()
    for t in threads.values():
        t.join()

    return results

def main():
    results = run_dag(DAG)
    print("\n[JOB MANAGER] Final Output (top word counts):")
    for word,count in results["sort"][:5]:
        print(f" {word:12s}{count}")

if __name__ == "__main__":
    main()