import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

/** Tests for the in-memory keyspace: {@link Store}. */
class StoreTest {

    private static final long NO_EXPIRY = Long.MAX_VALUE;

    private final Store store = new Store();

    private static long inThePast() {
        return System.currentTimeMillis() - 1_000;
    }

    private static long inTheFuture() {
        return System.currentTimeMillis() + 60_000;
    }

    @Nested
    @DisplayName("strings")
    class Strings {

        @Test
        void setThenGet() {
            store.setString("foo", "bar", NO_EXPIRY);
            assertEquals("bar", store.getString("foo"));
        }

        @Test
        void getMissingKeyReturnsNull() {
            assertNull(store.getString("nope"));
        }

        @Test
        void setOverwritesPreviousValueAndType() {
            store.rpush("k", List.of("a"));
            store.setString("k", "now-a-string", NO_EXPIRY);
            assertEquals(Store.Type.STRING, store.typeOf("k"));
            assertEquals("now-a-string", store.getString("k"));
        }

        @Test
        @DisplayName("GET on a non-string key returns null rather than the wrong type")
        void getOnListReturnsNull() {
            store.rpush("list", List.of("a"));
            assertNull(store.getString("list"));
        }
    }

    @Nested
    @DisplayName("expiry")
    class Expiry {

        @Test
        void keyWithFutureExpiryIsStillVisible() {
            store.setString("k", "v", inTheFuture());
            assertEquals("v", store.getString("k"));
            assertTrue(store.exists("k"));
        }

        @Test
        @DisplayName("an elapsed expiry hides the key from GET, EXISTS, TYPE and KEYS")
        void expiredKeyIsInvisible() {
            store.setString("k", "v", inThePast());
            assertNull(store.getString("k"));
            assertFalse(store.exists("k"));
            assertEquals(Store.Type.NONE, store.typeOf("k"));
            assertEquals(List.of(), store.keys());
        }

        @Test
        void keysListsOnlyLiveKeys() {
            store.setString("live", "v", NO_EXPIRY);
            store.setString("dead", "v", inThePast());
            assertEquals(List.of("live"), store.keys());
        }

        @Test
        @DisplayName("re-setting an expired key brings it back to life")
        void rewritingAnExpiredKeyRevivesIt() {
            store.setString("k", "old", inThePast());
            assertNull(store.getString("k")); // access reclaims the dead entry
            store.setString("k", "new", NO_EXPIRY);
            assertEquals("new", store.getString("k"));
        }

        @Test
        @DisplayName("a key written with no expiry never goes away")
        void keyWithoutExpiryPersists() {
            store.setString("k", "v", NO_EXPIRY);
            assertEquals("v", store.getString("k"));
            assertEquals(List.of("k"), store.keys());
        }
    }

    @Nested
    @DisplayName("generic operations")
    class Generic {

        @Test
        void typeReportsTheStoredValueType() {
            store.setString("s", "v", NO_EXPIRY);
            store.rpush("l", List.of("a"));
            store.xadd("x", 1, 1, List.of("f", "v"));
            assertEquals(Store.Type.STRING, store.typeOf("s"));
            assertEquals(Store.Type.LIST, store.typeOf("l"));
            assertEquals(Store.Type.STREAM, store.typeOf("x"));
            assertEquals(Store.Type.NONE, store.typeOf("missing"));
        }

        @Test
        void deleteReportsWhetherAKeyWasRemoved() {
            store.setString("k", "v", NO_EXPIRY);
            assertTrue(store.delete("k"));
            assertFalse(store.delete("k"));
        }
    }

    @Nested
    @DisplayName("INCR")
    class Incr {

        @Test
        @DisplayName("a missing key starts at zero")
        void incrementsMissingKeyFromZero() {
            assertEquals(1, store.incrBy("counter", 1));
            assertEquals("1", store.getString("counter"));
        }

        @Test
        void incrementsExistingValue() {
            store.setString("counter", "41", NO_EXPIRY);
            assertEquals(42, store.incrBy("counter", 1));
        }

        @Test
        void handlesNegativeAndLargeValues() {
            store.setString("counter", "10", NO_EXPIRY);
            assertEquals(4, store.incrBy("counter", -6));
            store.setString("big", Long.toString(Long.MAX_VALUE - 1), NO_EXPIRY);
            assertEquals(Long.MAX_VALUE, store.incrBy("big", 1));
        }

        @Test
        void rejectsNonNumericValues() {
            store.setString("k", "abc", NO_EXPIRY);
            assertThrows(NumberFormatException.class, () -> store.incrBy("k", 1));
        }

        @Test
        void rejectsWrongType() {
            store.rpush("l", List.of("a"));
            assertThrows(IllegalStateException.class, () -> store.incrBy("l", 1));
        }
    }

    @Nested
    @DisplayName("lists")
    class Lists {

        @Test
        void rpushAppendsAndReturnsNewLength() {
            assertEquals(2, store.rpush("l", List.of("a", "b")));
            assertEquals(3, store.rpush("l", List.of("c")));
            assertEquals(List.of("a", "b", "c"), store.lrange("l", 0, -1));
        }

        @Test
        @DisplayName("LPUSH inserts each element at the head, reversing the batch")
        void lpushPrependsInReverseOrder() {
            store.lpush("l", List.of("a", "b", "c"));
            assertEquals(List.of("c", "b", "a"), store.lrange("l", 0, -1));
        }

        @Test
        void llenCountsElements() {
            assertEquals(0, store.llen("missing"));
            store.rpush("l", List.of("a", "b"));
            assertEquals(2, store.llen("l"));
        }

        @Test
        void llenRejectsWrongType() {
            store.setString("s", "v", NO_EXPIRY);
            assertThrows(IllegalStateException.class, () -> store.llen("s"));
        }

        @Test
        void lrangeSupportsNegativeIndices() {
            store.rpush("l", List.of("a", "b", "c", "d", "e"));
            assertEquals(List.of("d", "e"), store.lrange("l", -2, -1));
            assertEquals(List.of("a", "b", "c", "d", "e"), store.lrange("l", 0, -1));
            assertEquals(List.of("b", "c"), store.lrange("l", 1, 2));
        }

        @Test
        @DisplayName("out-of-range LRANGE bounds are clamped rather than throwing")
        void lrangeClampsOutOfRangeBounds() {
            store.rpush("l", List.of("a", "b", "c"));
            assertEquals(List.of("a", "b", "c"), store.lrange("l", 0, 99));
            assertEquals(List.of("a", "b", "c"), store.lrange("l", -99, -1));
            assertEquals(List.of(), store.lrange("l", 5, 10));
            assertEquals(List.of(), store.lrange("l", 2, 1));
            assertEquals(List.of(), store.lrange("missing", 0, -1));
        }

        @Test
        void lpopRemovesFromTheHead() {
            store.rpush("l", List.of("a", "b", "c"));
            assertEquals(List.of("a"), store.lpop("l", 1));
            assertEquals(List.of("b", "c"), store.lpop("l", 5)); // count may exceed size
        }

        @Test
        @DisplayName("a list is deleted once its last element is popped")
        void lpopDeletesEmptiedList() {
            store.rpush("l", List.of("a"));
            store.lpop("l", 1);
            assertFalse(store.exists("l"));
            assertEquals(Store.Type.NONE, store.typeOf("l"));
        }

        @Test
        void lpopOnMissingKeyReturnsEmptyList() {
            assertEquals(List.of(), store.lpop("missing", 1));
        }

        @Test
        void pushRejectsWrongType() {
            store.setString("s", "v", NO_EXPIRY);
            assertThrows(IllegalStateException.class, () -> store.rpush("s", List.of("a")));
            assertThrows(IllegalStateException.class, () -> store.lpush("s", List.of("a")));
        }
    }

    @Nested
    @DisplayName("streams")
    class Streams {

        @Test
        void xaddStoresEntriesInOrder() {
            store.xadd("s", 1000, 0, List.of("temp", "36"));
            store.xadd("s", 1000, 1, List.of("temp", "37"));
            List<Store.StreamEntry> entries = store.streamEntries("s");
            assertEquals(2, entries.size());
            assertEquals("1000-0", entries.get(0).id);
            assertEquals("1000-1", entries.get(1).id);
            assertEquals(List.of("temp", "36"), entries.get(0).fields);
        }

        @Test
        @DisplayName("the entry ID is formatted as <ms>-<seq>")
        void entryIdCombinesMsAndSeq() {
            Store.StreamEntry e = store.xadd("s", 1526919030474L, 5, List.of("f", "v"));
            assertEquals("1526919030474-5", e.id);
            assertEquals(1526919030474L, e.ms);
            assertEquals(5, e.seq);
        }

        @Test
        @DisplayName("lastStreamEntry backs auto-generated IDs, so it must track the tail")
        void lastStreamEntryReturnsTheNewestEntry() {
            assertNull(store.lastStreamEntry("missing"));
            store.xadd("s", 1, 0, List.of("f", "v"));
            store.xadd("s", 2, 0, List.of("f", "v"));
            assertEquals("2-0", store.lastStreamEntry("s").id);
        }

        @Test
        void streamEntriesReturnsACopy() {
            store.xadd("s", 1, 0, List.of("f", "v"));
            store.streamEntries("s").clear();
            assertEquals(1, store.streamEntries("s").size());
        }

        @Test
        void xaddRejectsWrongType() {
            store.setString("s", "v", NO_EXPIRY);
            assertThrows(IllegalStateException.class, () -> store.xadd("s", 1, 0, List.of("f", "v")));
        }
    }
}
