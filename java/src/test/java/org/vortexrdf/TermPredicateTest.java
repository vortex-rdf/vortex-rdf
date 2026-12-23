package org.vortexrdf;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;
import org.vortexrdf.TermPredicate.CaseMap;

/**
 * A term predicate as a value, with no native call: its arguments read back as given. A dictionary checks them when
 * it tests the predicate (FilterCodesTest).
 */
class TermPredicateTest {
	@Test
	void ofTakesNoOption() {
		TermPredicate lt = TermPredicate.of("num_lt", "5");
		assertEquals("num_lt", lt.kind());
		assertEquals("5", lt.arg());
		assertEquals("", lt.flags());
		assertNull(lt.caseMap());
		assertFalse(lt.asStr());
		assertEquals(new TermPredicate("num_lt", "5", "", null, false), lt);
	}

	@Test
	void eachOptionAnswersANewPredicate() {
		TermPredicate plain = TermPredicate.of("contains", "\"b\"");
		TermPredicate full = plain.flags("i").caseMap(CaseMap.LOWER).asStr(true);
		TermPredicate built = new TermPredicate("contains", "\"b\"", "i", CaseMap.LOWER, true);
		assertEquals(built, full);
		assertEquals(built.hashCode(), full.hashCode());
		assertEquals(TermPredicate.of("contains", "\"b\""), plain);
		assertNotEquals(plain, full);
		assertEquals(plain, full.flags("").caseMap(null).asStr(false));
		assertEquals(CaseMap.UPPER, plain.caseMap(CaseMap.UPPER).caseMap());
	}

	@Test
	void aNullStringIsRefused() {
		assertThrows(NullPointerException.class, () -> TermPredicate.of(null, "5"));
		assertThrows(NullPointerException.class, () -> TermPredicate.of("num_lt", null));
		assertThrows(NullPointerException.class, () -> TermPredicate.of("regex", "a").flags(null));
	}
}
