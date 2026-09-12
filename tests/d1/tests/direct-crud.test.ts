import assert from "node:assert/strict";

import { fetchJson, resetDatabase, test } from "./fixture";

interface CrudResponse {
	ok: boolean;
	inserted: {
		id: string;
		minValue: string;
		maxValue: string;
		active: boolean;
		score: number;
		label: string;
		payload: number[];
		createdAt: string;
		metadata: {
			kind: string;
			nested: {
				enabled: boolean;
				count: number;
			};
		};
		note: string | null;
	};
	queried: {
		id: string;
		minValue: string;
		maxValue: string;
	};
	updatedCount: number;
	deletedCount: number;
}

interface QueryCoverageResponse {
	ok: boolean;
	modelFirstPostId: string;
	nestedAuthorId: string;
	helperAuthorId: string;
	paginatedPostId: string;
	nullLabel: string;
	acceptedBindingCount: number;
	acceptedBindingRows: number;
	rejectedBindingError: string;
	wideParentId: string;
	wideChildId: string;
	wideJsonInsertCount: number;
}

interface DecodeFailureResponse {
	ok: boolean;
	error: string;
}

interface OrderedFiltersResponse {
	ok: boolean;
	runtimeBoundaries: Record<"lt" | "lte" | "gt" | "gte", string[]>;
	helperBoundaries: OrderedFiltersResponse["runtimeBoundaries"] & {
		range: string[];
		exclusiveRange: string[];
	};
	derivedRange: string[];
	keyset: string[];
	authorsInRange: string[];
	nested: [string, string[]][];
	updateSql: string;
	updatedCount: number;
	afterUpdate: [string, string][];
	nestedUpdateSql: string;
	nestedUpdatedCount: number;
	afterNestedUpdate: [string, string][];
	nestedDeleteSql: string;
	deletedCount: number;
	remaining: string[];
	largeRange: string[];
	largeKeyset: string[];
	numericRange: string[];
	largeDerivedRange: string[];
	largeUpdatedCount: number;
	largeAfterUpdate: [string, string][];
	largeDeletedCount: number;
	largeRemaining: string[];
}

test("ordered filters execute exact boundaries, grouped relation ranges, and mutations on D1", async ({
	miniflare,
}) => {
	await resetDatabase(miniflare);
	const result = await fetchJson<OrderedFiltersResponse>(
		miniflare,
		"/__test/ordered-filters",
		{ method: "POST" },
	);

	assert.equal(result.ok, true);
	const boundaries = {
		lt: ["17"],
		lte: ["17", "18"],
		gt: ["65"],
		gte: ["64", "65"],
	};
	assert.deepEqual(result.runtimeBoundaries, boundaries);
	assert.deepEqual(result.helperBoundaries, {
		...boundaries,
		range: ["18", "64"],
		exclusiveRange: ["18", "64"],
	});
	assert.deepEqual(result.derivedRange, ["18", "64"]);
	assert.deepEqual(result.keyset, ["64"]);
	assert.deepEqual(result.authorsInRange, ["2"]);
	assert.deepEqual(result.nested, [
		["1", []],
		["2", ["18", "64"]],
		["3", []],
	]);
	assert.equal(
		result.updateSql,
		'UPDATE "post" AS "t0" SET "title" = ?1 WHERE ("t0"."id" >= CAST(?2 AS INTEGER) AND "t0"."id" < CAST(?3 AS INTEGER))',
	);
	assert.equal(result.updatedCount, 2);
	assert.deepEqual(result.afterUpdate, [
		["17", "original"],
		["18", "range-updated"],
		["64", "range-updated"],
		["65", "original"],
	]);
	assert.equal(result.nestedUpdateSql.match(/EXISTS/g)?.length, 2);
	assert.ok(result.nestedUpdateSql.includes('SET "title" = ?1'));
	assert.ok(
		result.nestedUpdateSql.includes(
			'("t2"."id" >= CAST(?2 AS INTEGER) AND "t2"."id" < CAST(?3 AS INTEGER))',
		),
	);
	assert.equal(result.nestedUpdatedCount, 2);
	assert.deepEqual(result.afterNestedUpdate, [
		["17", "original"],
		["18", "nested-updated"],
		["64", "nested-updated"],
		["65", "original"],
	]);
	assert.equal(result.nestedDeleteSql.match(/EXISTS/g)?.length, 2);
	assert.ok(
		result.nestedDeleteSql.includes(
			'("t2"."id" >= CAST(?1 AS INTEGER) AND "t2"."id" < CAST(?2 AS INTEGER))',
		),
	);
	assert.equal(result.deletedCount, 2);
	assert.deepEqual(result.remaining, ["17", "65"]);
	const first = "9007199254740993";
	const second = "9007199254740994";
	const third = "9007199254740995";
	const beforeDigitBoundary = "9999999999999999";
	const digitBoundary = "10000000000000000";
	assert.deepEqual(result.largeRange, [first, second]);
	assert.deepEqual(result.largeDerivedRange, [first, second]);
	assert.deepEqual(result.largeKeyset, [second]);
	assert.deepEqual(result.numericRange, [beforeDigitBoundary, digitBoundary]);
	assert.equal(result.largeUpdatedCount, 1);
	assert.deepEqual(result.largeAfterUpdate, [
		[first, "large-original"],
		[second, "large-updated"],
		[third, "large-original"],
		[beforeDigitBoundary, "large-original"],
		[digitBoundary, "large-original"],
	]);
	assert.equal(result.largeDeletedCount, 2);
	assert.deepEqual(result.largeRemaining, [
		third,
		beforeDigitBoundary,
		digitBoundary,
	]);
});

test("direct D1 operations cover scalar transport, relations, query features, limits, and safe decoding", async ({
	miniflare,
}) => {
	const result = await fetchJson<CrudResponse>(miniflare, "/__test/crud", {
		method: "POST",
	});

	assert.equal(result.ok, true);
	assert.equal(result.inserted.minValue, "-9223372036854775808");
	assert.equal(result.inserted.maxValue, "9223372036854775807");
	assert.equal(result.inserted.active, true);
	assert.equal(result.inserted.score, 1234.5);
	assert.equal(result.inserted.label, "edge-values");
	assert.deepEqual(result.inserted.payload, [0, 1, 2, 127, 128, 254, 255]);
	assert.equal(result.inserted.createdAt, "2026-07-14T12:34:56.123456+00:00");
	assert.deepEqual(result.inserted.metadata, {
		kind: "d1-probe",
		nested: {
			enabled: true,
			count: 7,
		},
	});
	assert.equal(result.inserted.note, null);
	assert.equal(result.queried.id, result.inserted.id);
	assert.equal(result.queried.minValue, "-9223372036854775808");
	assert.equal(result.queried.maxValue, "9223372036854775807");
	assert.equal(result.updatedCount, 1);
	assert.equal(result.deletedCount, 1);

	await resetDatabase(miniflare);

	const queryCoverage = await fetchJson<QueryCoverageResponse>(
		miniflare,
		"/__test/query-coverage",
		{
			method: "POST",
		},
	);

	assert.equal(queryCoverage.ok, true);
	assert.equal(queryCoverage.modelFirstPostId, "-9223372036854775808");
	assert.equal(queryCoverage.nestedAuthorId, "9223372036854775806");
	assert.equal(queryCoverage.helperAuthorId, queryCoverage.nestedAuthorId);
	assert.equal(queryCoverage.paginatedPostId, "-9223372036854775807");
	assert.equal(queryCoverage.nullLabel, "charlie-null");
	assert.equal(queryCoverage.acceptedBindingCount, 100);
	assert.equal(queryCoverage.acceptedBindingRows, 3);
	assert.match(queryCoverage.rejectedBindingError, /101 bound parameters/);
	assert.match(queryCoverage.rejectedBindingError, /allowed limit of 100/);
	assert.equal(queryCoverage.wideParentId, "9223372036854775807");
	assert.equal(queryCoverage.wideChildId, "-9223372036854775808");
	assert.equal(queryCoverage.wideJsonInsertCount, 3);

	await resetDatabase(miniflare);

	const decodeFailure = await fetchJson<DecodeFailureResponse>(
		miniflare,
		"/__test/direct-decode-error",
		{
			method: "POST",
		},
	);

	assert.equal(decodeFailure.ok, true);
	assert.match(decodeFailure.error, /failed to decode D1 result/);
	assert.match(decodeFailure.error, /not-an-integer/);
});
