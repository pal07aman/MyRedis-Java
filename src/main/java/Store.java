import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * The in-memory keyspace. Supports string, list and stream value types, plus
 * per-key expiry. Expiry is handled lazily (on access) like real Redis.
 */
public final class Store {

    public enum Type {
        NONE("none"),
        STRING("string"),
        LIST("list"),
        STREAM("stream");

        public final String label;
        Type(String label) { this.label = label; }
    }

    /** A single stream entry: an ID plus an ordered list of field/value pairs. */
    public static final class StreamEntry {
        public final String id;       // "<ms>-<seq>"
        public final long ms;
        public final long seq;
        public final List<String> fields; // [f1, v1, f2, v2, ...]

        public StreamEntry(long ms, long seq, List<String> fields) {
            this.ms = ms;
            this.seq = seq;
            this.id = ms + "-" + seq;
            this.fields = fields;
        }
    }

    private static final class Entry {
        Type type;
        String stringValue;
        List<String> listValue;
        List<StreamEntry> streamValue;
        long expiryAt = Long.MAX_VALUE; // absolute millis; MAX = no expiry
    }

    private final ConcurrentHashMap<String, Entry> map = new ConcurrentHashMap<>();

    private boolean expired(Entry e) {
        return e.expiryAt != Long.MAX_VALUE && System.currentTimeMillis() > e.expiryAt;
    }

    private Entry live(String key) {
        Entry e = map.get(key);
        if (e == null) {
            return null;
        }
        if (expired(e)) {
            map.remove(key, e);
            return null;
        }
        return e;
    }

    // --- String operations ---

    public synchronized void setString(String key, String value, long expiryAt) {
        Entry e = new Entry();
        e.type = Type.STRING;
        e.stringValue = value;
        e.expiryAt = expiryAt;
        map.put(key, e);
    }

    public synchronized String getString(String key) {
        Entry e = live(key);
        if (e == null || e.type != Type.STRING) {
            return null;
        }
        return e.stringValue;
    }

    // --- Generic operations ---

    public Type typeOf(String key) {
        Entry e = live(key);
        return e == null ? Type.NONE : e.type;
    }

    public boolean exists(String key) {
        return live(key) != null;
    }

    public synchronized boolean delete(String key) {
        return map.remove(key) != null;
    }

    public List<String> keys() {
        List<String> result = new ArrayList<>();
        for (Map.Entry<String, Entry> me : map.entrySet()) {
            if (!expired(me.getValue())) {
                result.add(me.getKey());
            }
        }
        return result;
    }

    /** Used by INCR: returns the entry as a long, creating it at 0 if absent. */
    public synchronized long incrBy(String key, long delta) {
        Entry e = live(key);
        if (e == null) {
            e = new Entry();
            e.type = Type.STRING;
            e.stringValue = "0";
            map.put(key, e);
        }
        if (e.type != Type.STRING) {
            throw new IllegalStateException("WRONGTYPE");
        }
        long current;
        try {
            current = Long.parseLong(e.stringValue);
        } catch (NumberFormatException ex) {
            throw new NumberFormatException("not an integer");
        }
        long updated = current + delta;
        e.stringValue = Long.toString(updated);
        return updated;
    }

    // --- List operations ---

    public synchronized int rpush(String key, List<String> values) {
        Entry e = live(key);
        if (e == null) {
            e = new Entry();
            e.type = Type.LIST;
            e.listValue = new ArrayList<>();
            map.put(key, e);
        }
        if (e.type != Type.LIST) {
            throw new IllegalStateException("WRONGTYPE");
        }
        e.listValue.addAll(values);
        return e.listValue.size();
    }

    public synchronized int lpush(String key, List<String> values) {
        Entry e = live(key);
        if (e == null) {
            e = new Entry();
            e.type = Type.LIST;
            e.listValue = new ArrayList<>();
            map.put(key, e);
        }
        if (e.type != Type.LIST) {
            throw new IllegalStateException("WRONGTYPE");
        }
        for (String v : values) {
            e.listValue.add(0, v);
        }
        return e.listValue.size();
    }

    public synchronized int llen(String key) {
        Entry e = live(key);
        if (e == null) {
            return 0;
        }
        if (e.type != Type.LIST) {
            throw new IllegalStateException("WRONGTYPE");
        }
        return e.listValue.size();
    }

    public synchronized List<String> lrange(String key, int start, int stop) {
        Entry e = live(key);
        if (e == null || e.type != Type.LIST) {
            return new ArrayList<>();
        }
        int size = e.listValue.size();
        if (start < 0) start = Math.max(size + start, 0);
        if (stop < 0) stop = size + stop;
        if (start >= size || start > stop) {
            return new ArrayList<>();
        }
        if (stop >= size) stop = size - 1;
        return new ArrayList<>(e.listValue.subList(start, stop + 1));
    }

    /** LPOP returning up to {@code count} elements (count=1 for the classic form). */
    public synchronized List<String> lpop(String key, int count) {
        Entry e = live(key);
        if (e == null || e.type != Type.LIST) {
            return new ArrayList<>();
        }
        List<String> popped = new ArrayList<>();
        for (int i = 0; i < count && !e.listValue.isEmpty(); i++) {
            popped.add(e.listValue.remove(0));
        }
        if (e.listValue.isEmpty()) {
            map.remove(key);
        }
        return popped;
    }

    // --- Stream operations ---

    public synchronized StreamEntry xadd(String key, long ms, long seq, List<String> fields) {
        Entry e = live(key);
        if (e == null) {
            e = new Entry();
            e.type = Type.STREAM;
            e.streamValue = new ArrayList<>();
            map.put(key, e);
        }
        if (e.type != Type.STREAM) {
            throw new IllegalStateException("WRONGTYPE");
        }
        StreamEntry entry = new StreamEntry(ms, seq, fields);
        e.streamValue.add(entry);
        return entry;
    }

    public synchronized StreamEntry lastStreamEntry(String key) {
        Entry e = live(key);
        if (e == null || e.type != Type.STREAM || e.streamValue.isEmpty()) {
            return null;
        }
        return e.streamValue.get(e.streamValue.size() - 1);
    }

    public synchronized List<StreamEntry> streamEntries(String key) {
        Entry e = live(key);
        if (e == null || e.type != Type.STREAM) {
            return new ArrayList<>();
        }
        return new ArrayList<>(e.streamValue);
    }

    /** Bulk-load a string key (used by the RDB loader). */
    public void loadString(String key, String value, long expiryAt) {
        Entry e = new Entry();
        e.type = Type.STRING;
        e.stringValue = value;
        e.expiryAt = expiryAt;
        map.put(key, e);
    }
}
