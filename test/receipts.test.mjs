import assert from 'node:assert/strict';
import { test } from 'node:test';
import { createContext } from '../dist/context.js';
import { decodeAES, encodeAES } from '../dist/utils.js';
import { sendMessageFactory, ZaloPartialSendError } from '../dist/apis/sendMessage.js';

const key = Buffer.alloc(16, 7).toString('base64');
const service = ['https://fixture.invalid'];

function envelope(data) {
    const encrypted = encodeAES(key, '{"error_code":0,"data":' + data + '}');
    return Response.json({ error_code: 0, data: encrypted });
}

function fixture(transport, uploadAttachment) {
    const ctx = Object.assign(createContext(), {
        cookie: { async getCookieString() { return ''; } },
        userAgent: 'offline-test',
        secretKey: key,
        settings: { features: { sharefile: { max_file: 10 } } },
    });
    ctx.options.logging = false;
    const calls = [];
    ctx.options.polyfill = (url, options) => {
        assert.equal(new URL(url).host, 'fixture.invalid');
        calls.push(options);
        return transport(options, calls.length);
    };
    return {
        calls,
        send: sendMessageFactory(ctx, { zpwServiceMap: { chat: service, group: service, file: service }, uploadAttachment }),
    };
}

test('validate receipts while preserving decimal identifiers and legacy successful results', async () => {
    const exact = { receiptMode: 'exact' };
    for (const [id, expectedLegacy, expectedExact] of [
        ['123', { msgId: 123 }, '123'],
        ['"000123"', { msgId: '000123' }, '000123'],
        ['9007199254740991', { msgId: Number.MAX_SAFE_INTEGER }, String(Number.MAX_SAFE_INTEGER)],
        ['9007199254740993', { msgId: 9007199254740992, msgIdExact: '9007199254740993' }, '9007199254740993'],
        ['"9007199254740993"', { msgId: '9007199254740993' }, '9007199254740993'],
    ]) {
        const { send, calls } = fixture(() => envelope('{"extra":5,"msgId":' + id + '}'));
        assert.deepEqual((await send('one', 'fixture')).message, { extra: 5, ...expectedLegacy });
        assert.deepEqual((await send('two', 'fixture', undefined, exact)).message, { extra: 5, msgId: expectedExact });
        assert.equal(calls.length, 2);
    }
});

test('absent, fractional and malformed identifiers never produce an acceptance receipt', async () => {
    for (const data of ['null', '{}', '{"msgId":0}', '{"msgId":"00"}', '{"msgId":"1e5"}', '{"msgId":-1}',
        '{"msgId":1.0000000000000001}', '{"msgId":{}}', '{"msgId":"NaN"}']) {
        const { send, calls } = fixture(() => envelope(data));
        await assert.rejects(send('one', 'fixture'), (error) => error.phase === 'response' && /delivery is unknown/.test(error.message));
        assert.equal(calls.length, 1);
    }
});

test('compound send reports all confirmed parts including ones that finish after a failed request', async () => {
    const uploaded = ['1', '2'].map((photoId) => ({ fileType: 'image', photoId, width: 10, height: 10, totalSize: 1 }));
    const { calls, send } = fixture(async (_, n) => {
        if (n === 1) return envelope('{"msgId":51}');
        if (n === 2) return envelope('{}');
        await new Promise((resolve) => setTimeout(resolve, 5));
        return envelope('{"msgId":9007199254740993}');
    }, async () => uploaded);
    await assert.rejects(send({ msg: 'caption', attachments: ['a.jpg', 'b.jpg'] }, 'fixture', undefined, { receiptMode: 'exact' }), (error) => {
        assert.ok(error instanceof ZaloPartialSendError);
        assert.deepEqual(error.confirmed, { message: { msgId: '51' }, attachment: [{ index: 1, receipt: { msgId: '9007199254740993' } }] });
        assert.equal(error.cause.phase, 'response');
        return true;
    });
    assert.equal(calls.length, 3);
});

test('upload failure after separate text acknowledgement preserves text receipt', async () => {
    const failure = new Error('upload fixture');
    const { calls, send } = fixture(() => envelope('{"msgId":123}'), async () => { throw failure; });
    await assert.rejects(send({ msg: 'caption', attachments: ['a.mp4'] }, 'fixture'), (error) => {
        assert.deepEqual(error.confirmed, { message: { msgId: 123 }, attachment: [] });
        assert.equal(error.cause, failure);
        return true;
    });
    assert.equal(calls.length, 1);
});

test('pre-abort and unsupported attachment cancellation dispatch nothing; in-flight text abort is passed to transport once', async () => {
    const controller = new AbortController();
    const { calls, send } = fixture((options) => {
        assert.equal(options.signal, controller.signal);
        controller.abort();
        return Promise.reject(controller.signal.reason);
    });
    await assert.rejects(send('one', 'fixture', undefined, { signal: AbortSignal.abort() }), { name: 'AbortError' });
    await assert.rejects(send({ msg: 'caption', attachments: ['x.jpg'] }, 'fixture', undefined, { signal: controller.signal }), /text-only/);
    assert.equal(calls.length, 0);
    await assert.rejects(send('two', 'fixture', undefined, { signal: controller.signal }));
    assert.equal(calls.length, 1);
});

test('generates monotonic clientIds and accepts valid custom clientId for text-only sends', async () => {
    const { calls, send } = fixture(() => envelope('{"msgId":101}'));
    await send('a', 'fixture', undefined, { receiptMode: 'exact' });
    await send('b', 'fixture', undefined, { receiptMode: 'exact' });
    await send('c', 'fixture', undefined, { receiptMode: 'exact', clientId: '999000111' });

    const clientIds = calls.map((opts) => {
        const encrypted = opts.body.get('params');
        return JSON.parse(decodeAES(key, encrypted)).clientId;
    });
    assert.ok(clientIds[1] > clientIds[0], `expected strictly increasing clientIds: ${clientIds[0]} < ${clientIds[1]}`);
    assert.equal(clientIds[2], 999000111);

    await assert.rejects(send('d', 'fixture', undefined, { clientId: 'abc' }), /Invalid clientId/);
    await assert.rejects(send('d', 'fixture', undefined, { clientId: '0' }), /Invalid clientId/);
    await assert.rejects(send({ msg: 'cap', attachments: ['x.jpg'] }, 'fixture', undefined, { clientId: '123' }), /text-only/);
    assert.equal(calls.length, 3);
});
