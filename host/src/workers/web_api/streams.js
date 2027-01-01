(function (kit) {
  "use strict";
  const {
    Promise, Proxy, RangeError, TypeError, Uint8Array, WeakMap, apply, asyncIterator, asyncIteratorPrototype,
    create, defineProperty, freeze, interfacePrototype, isFinite, isObject, isSafeInteger,
    markPromiseHandled, ownKeys, react, reserve, setPrototypeOf, toStringTag, trunc, weakGet, weakSet,
    bodyOwnerOpen, bodyDemand, bodyReadReady, bodyChunk, bodySnapshot, bodyTextChunk, bodyEnd,
    snapshotBytes, bytesFromSnapshot, bufferFromFixed, bytesFromText,
    watchBody, abortReason,
  } = kit;

  const streams = new WeakMap();
  const controllers = new WeakMap();
  const readers = new WeakMap();
  const iterators = new WeakMap();
  const watchedClosedPromises = new WeakMap();
  const endOfIteration = freeze({ __proto__: null });

  const slot = (map, object, name) => {
    const state = weakGet(map, object);
    if (state === undefined) throw new TypeError(`invalid ${name} receiver`);
    return state;
  };
  const streamOf = (object) => slot(streams, object, "ReadableStream");
  const controllerOf = (object) => slot(controllers, object, "ReadableStreamDefaultController");
  const readerOf = (object) => slot(readers, object, "ReadableStreamDefaultReader");

  const resolved = (value) => new Promise((resolve) => resolve(value));
  const rejected = (reason) => new Promise((_resolve, reject) => reject(reason));
  const capability = () => {
    const entry = { __proto__: null, promise: undefined, resolve: undefined, reject: undefined };
    entry.promise = new Promise((resolve, reject) => {
      entry.resolve = resolve;
      entry.reject = reject;
    });
    return entry;
  };

  // Adopt an internal operation with the normal Promise resolution job, but use its
  // intrinsic reaction even if the public Promise prototype has been replaced.
  const adopt = (promise) => ({
    __proto__: null,
    then(resolve, reject) { react(promise, resolve, reject); },
  });
  const adoptRejection = (reason) => {
    const failure = capability();
    markPromiseHandled(failure.promise);
    failure.reject(reason);
    return adopt(failure.promise);
  };
  // Web IDL's default rejection steps return a rejected Promise for adoption.
  const finishCancel = (promise) => react(promise, () => undefined, adoptRejection);

  // Tee steps can synchronously visit a chain of branches. Keep their continuations
  // off the JS stack while preserving their order within the current call.
  const work = (run, next) => ({ __proto__: null, run, next });
  const runWork = (entry) => {
    while (entry !== null) entry = entry.run(entry.next);
  };

  const queue = () => ({ __proto__: null, first: null, last: null });
  const append = (queue, item) => {
    const node = { __proto__: null, item, next: null };
    if (queue.last === null) queue.first = node;
    else queue.last.next = node;
    queue.last = node;
  };
  const take = (queue) => {
    const node = queue.first;
    queue.first = node.next;
    if (queue.first === null) queue.last = null;
    return node.item;
  };
  const currentReader = (stream) => {
    const reader = stream.reader;
    if (reader === null || reader.cell === undefined || bodyOwnerOpen(reader.cell)) return reader;
    // Rust can detach a collector without running JavaScript. Its private
    // reader has no public promises, so retire the stale lock at next access.
    stream.reader = reader.stream = null;
    reader.requests.first = reader.requests.last = null;
    return null;
  };
  const firstRequest = (reader) => {
    if (reader === null) return undefined;
    const requests = reader.requests;
    while (requests.first !== null) {
      const request = requests.first.item;
      if (request.cell === undefined || bodyDemand(request.cell)) return request;
      take(requests);
    }
  };
  const failRead = (request, reason) => {
    if (request.cell === undefined) request.error(reason);
    else bodyEnd(request.cell, "error", reason);
  };
  const finishRead = (request) => {
    if (request.cell === undefined) request.close();
    else bodyEnd(request.cell, "end");
  };
  const giveChunk = (stream, request, chunk, representation, signal = stream.signal) => {
    const reason = signal === undefined ? undefined : abortReason(signal);
    if (reason !== undefined) {
      if (stream.signal !== undefined) abortUnreadBody(stream, reason);
      failRead(request, reason);
      return;
    }
    if (request.cell !== undefined && !bodyDemand(request.cell)) return;
    unwatch(stream);
    if (request.tee?.copy) {
      request.chunk(chunk, representation);
      return;
    }
    try {
      if (representation === "text") {
        if (request.cell !== undefined) {
          bodyTextChunk(request.cell, chunk);
          return;
        }
        if (request.text !== undefined) {
          request.text(chunk);
          return;
        }
        chunk = bytesFromText(chunk);
      } else if (representation === "fixed") {
        if (request.fixed !== undefined) {
          request.fixed(chunk);
          return;
        }
        const buffer = request.cell === undefined ? bufferFromFixed(chunk) : chunk.buffer;
        chunk = new Uint8Array(buffer);
      } else if (representation === "snapshot") {
        if (request.cell !== undefined) {
          bodySnapshot(request.cell, chunk);
          return;
        }
        if (request.snapshot !== undefined) {
          request.snapshot(chunk);
          return;
        }
        chunk = bytesFromSnapshot(chunk);
      }
    } catch (error) {
      if (request.cell === undefined) failRead(request, error);
      else bodyEnd(request.cell, "cancel", error);
      return;
    }
    if (request.cell === undefined) request.chunk(chunk);
    else bodyChunk(request.cell, chunk);
  };
  const resetChunks = (stream) => {
    stream.chunks.first = stream.chunks.last = null;
    stream.totalSize = 0;
  };
  const detachReads = (reader) => {
    const requests = reader.requests;
    // A public result can run a then getter during resolution. The whole list already
    // belongs to this terminal transition when that getter reenters the stream.
    reader.requests = queue();
    return requests;
  };
  const errorReads = (reader, error) => {
    const requests = detachReads(reader);
    while (requests.first !== null) failRead(take(requests), error);
  };
  const closeReads = (requests, next) => {
    while (requests.first !== null) {
      const request = take(requests);
      if (request.closeTee !== undefined) {
        if (requests.first !== null) next = work((tail) => closeReads(requests, tail), next);
        return request.closeTee(next);
      }
      finishRead(request);
    }
    return next;
  };
  const closeStream = (stream, next) => {
    stream.state = "closed";
    unwatch(stream);
    const reader = currentReader(stream);
    if (reader === null) return next;
    reader.closed.resolve(undefined);
    return closeReads(detachReads(reader), next);
  };
  const clearAlgorithms = (stream) => {
    stream.pull = stream.cancel = stream.size = undefined;
    stream.pullPending = false;
    stream.controller = stream.teeBranch = null;
  };
  const finishAlgorithms = (stream) => {
    stream.onError = undefined;
    clearAlgorithms(stream);
  };
  const errorStream = (stream, error) => {
    if (stream.state === "readable") {
      resetChunks(stream);
      clearAlgorithms(stream);
      const reader = currentReader(stream);
      if (reader !== null) {
        stream.errorDelivery = { __proto__: null, closed: reader.closed, requests: detachReads(reader) };
      }
      stream.error = error;
      stream.state = "errored";
    }
    if (stream.state !== "errored") return;
    // Abort delivery can resume after a deep-stack interruption. Keep the
    // terminal handoffs attached until they have each completed.
    const delivery = stream.errorDelivery;
    if (delivery !== null) {
      markPromiseHandled(delivery.closed.promise);
      delivery.closed.reject(stream.error);
      const requests = delivery.requests;
      while (requests.first !== null) {
        failRead(requests.first.item, stream.error);
        take(requests);
      }
      stream.errorDelivery = null;
    }
    if (stream.abortBranch !== null) {
      const branch = stream.abortBranch;
      branch.tee.canceled.resolve(undefined);
      stream.abortBranch = null;
    }
    stream.onError?.();
    unwatch(stream);
    finishAlgorithms(stream);
  };
  const stopWatchingClosed = (promise) => {
    const watched = weakGet(watchedClosedPromises, promise);
    if (watched === undefined) return;
    watched.observer.target = null;
    weakSet(watchedClosedPromises, promise, undefined);
  };
  const abortWatchedClosed = (watched, reason) => {
    markPromiseHandled(watched.promise);
    watched.reject(reason);
    stopWatchingClosed(watched.promise);
  };
  const watchClosed = (reader, closed) => {
    const stream = reader.stream;
    if (stream?.state !== "readable" || stream.signal === undefined ||
        weakGet(watchedClosedPromises, closed.promise) !== undefined) return;
    // The promise can outlive the reader. Keep the dependent signal and its
    // rejection alive while the promise is reachable, without keeping the body.
    const watched = {
      __proto__: null, signal: stream.signal, promise: closed.promise, reject: closed.reject, observer: null,
    };
    const observer = watchBody(watched.signal, watched, abortWatchedClosed);
    if (observer !== null) {
      watched.observer = observer;
      weakSet(watchedClosedPromises, watched.promise, watched);
    }
  };
  const unwatch = (stream) => {
    if (stream.observer !== null) {
      if (stream.reader !== null) stopWatchingClosed(stream.reader.closed.promise);
      stream.observer.target = null;
      stream.observer = null;
    }
    stream.signal = undefined;
  };
  const abortUnreadBody = (stream, reason) => {
    if (stream.state === "closed") return;
    const branch = stream.teeBranch;
    if (branch !== null) {
      branch.aborted = true;
      stream.abortBranch = branch;
    }
    errorStream(stream, reason);
  };
  const checkBodyAbort = (stream) => {
    if (stream.signal === undefined) return undefined;
    const reason = abortReason(stream.signal);
    if (reason !== undefined) abortUnreadBody(stream, reason);
    return reason;
  };
  const cancelStream = (stream, reason) => {
    let frames = null;
    let promise;
    for (;;) {
      stream.disturbed = true;
      checkBodyAbort(stream);
      if (stream.state === "closed") {
        promise = resolved(undefined);
        break;
      }
      if (stream.state === "errored") {
        promise = rejected(stream.error);
        break;
      }
      resetChunks(stream);
      runWork(closeStream(stream, null));
      const branch = stream.teeBranch;
      if (branch === null) {
        const cancel = stream.cancel;
        try {
          promise = cancel === undefined ? resolved(undefined) : cancel(reason);
        } finally {
          finishAlgorithms(stream);
        }
        promise = finishCancel(promise);
        break;
      }

      finishAlgorithms(stream);
      branch.canceled = true;
      branch.reason = reason;
      const tee = branch.tee;
      const first = tee.branches[0];
      const second = tee.branches[1];
      if (first.aborted || second.aborted) {
        promise = resolved(undefined);
        break;
      }
      if (!first.canceled || !second.canceled) {
        promise = finishCancel(tee.canceled.promise);
        break;
      }
      // Both branches are closed before moving upstream. Install the shared result
      // for this pair after the upstream cancel operation has started.
      frames = { __proto__: null, shared: tee.canceled, next: frames };
      stream = tee.stream;
      reason = [first.reason, second.reason];
    }
    while (frames !== null) {
      frames.shared.resolve(adopt(promise));
      promise = finishCancel(frames.shared.promise);
      frames = frames.next;
    }
    return promise;
  };

  const desiredSize = (stream) => {
    if (stream.state === "errored") return null;
    if (stream.state === "closed") return 0;
    return stream.highWaterMark - stream.totalSize;
  };
  const canEnqueue = (stream) => stream.state === "readable" && !stream.closeRequested;

  // A pending tee read can be driven by either branch. Follow its live requests
  // down to the owning body, without retaining that body on the tee itself.
  // Null denotes independent demand, and undefined denotes no demand.
  const pendingDemand = (stream, allowed, next = null, notify = false) => {
    let found;
    for (;;) {
      if (canEnqueue(stream)) {
        if (desiredSize(stream) > 0) return null;
        const request = firstRequest(currentReader(stream));
        if (request !== undefined) {
          const tee = request.tee;
          if (tee !== undefined && !tee.independent) {
            next = { __proto__: null, stream: tee.branches[1].state, next };
            stream = tee.branches[0].state;
            continue;
          }
          const cell = request.cell;
          if (cell === undefined) return null;
          if (cell === allowed) return cell;
          if (notify) bodyReadReady(cell);
          found ??= cell;
        }
      }
      if (next === null) return found;
      stream = next.stream;
      next = next.next;
    }
  };
  const teeDemand = (tee) => pendingDemand(tee.branches[0].state, undefined,
    { __proto__: null, stream: tee.branches[1].state, next: null });
  const canFulfillRead = (request) => request !== undefined &&
    (request.tee === undefined || request.tee.independent || teeDemand(request.tee) !== undefined);
  const guardedTeeRead = (request) => request?.tee !== undefined && !request.tee.independent;
  const onPull = (stream, promise) => {
    react(promise, () => {
      stream.pulling = false;
      if (stream.pullPending) runWork(callPullIfNeeded(stream, null));
    }, (error) => errorStream(stream, error));
  };
  const callPullIfNeeded = (stream, next, allowed) => {
    if (!canEnqueue(stream) || !stream.started) return next;
    if (checkBodyAbort(stream) !== undefined) return next;
    const demand = pendingDemand(stream, allowed);
    if (demand === undefined) {
      if (!guardedTeeRead(firstRequest(currentReader(stream)))) stream.pullPending = false;
      return next;
    }
    if (stream.pulling) {
      stream.pullPending = true;
      return next;
    }
    if (demand !== null && demand !== allowed) {
      // Any eligible branch can resume this pull. A branch that disappears
      // before its turn must not strand the other waiting branches.
      stream.pullPending = true;
      pendingDemand(stream, undefined, null, true);
      return next;
    }
    stream.pullPending = false;
    stream.pulling = true;
    const branch = stream.teeBranch;
    if (branch !== null) {
      const settle = work((tail) => {
        onPull(stream, resolved(undefined));
        return tail;
      }, next);
      return branch.tee.pull(settle, demand);
    }
    const pull = stream.pull;
    onPull(stream, pull === undefined ? resolved(undefined) : pull(stream.controller));
    return next;
  };

  const closeController = (stream, next) => {
    if (!canEnqueue(stream)) return next;
    stream.closeRequested = true;
    if (stream.chunks.first === null) {
      finishAlgorithms(stream);
      return closeStream(stream, next);
    }
    return next;
  };
  const enqueueController = (stream, chunk, representation) => {
    if (!canEnqueue(stream) || checkBodyAbort(stream) !== undefined) return;
    const reader = currentReader(stream);
    const request = firstRequest(reader);
    if (canFulfillRead(request) && (request.tee === undefined || stream.chunks.first === null)) {
      take(reader.requests);
      giveChunk(stream, request, chunk, representation);
    } else {
      try {
        const size = stream.size;
        // The Streams default size is one. A provided callback returns an IDL double.
        const amount = size === undefined ? 1 : +size(chunk);
        if (!isFinite(amount) || amount < 0) throw new RangeError("invalid stream chunk size");
        if (stream.state !== "readable") return;
        append(stream.chunks, { __proto__: null, chunk, representation, size: amount });
        stream.totalSize += amount;
      } catch (error) {
        errorStream(stream, error);
        throw error;
      }
      // The size callback can revive a dormant tee read before the chunk is
      // queued. Give it the oldest chunk before checking for another pull.
      const waitingReader = currentReader(stream);
      const waiting = firstRequest(waitingReader);
      if (waiting?.tee !== undefined && canFulfillRead(waiting)) {
        runWork(resumeTee(waitingReader, waiting, null));
        return;
      }
    }
    runWork(callPullIfNeeded(stream, null));
  };

  const acquireReader = (stream, cell) => {
    if (currentReader(stream) !== null) throw new TypeError("ReadableStream is locked");
    const closed = capability();
    const reader = { __proto__: null, stream, cell, requests: queue(), closed };
    stream.reader = reader;
    if (stream.state === "closed") closed.resolve(undefined);
    if (stream.state === "errored") {
      markPromiseHandled(closed.promise);
      closed.reject(stream.error);
    }
    return reader;
  };
  const releaseReader = (reader) => {
    const stream = reader.stream;
    if (stream === null) return;
    const closed = reader.closed.promise;
    if (stream.state !== "readable") reader.closed = capability();
    markPromiseHandled(reader.closed.promise);
    reader.closed.reject(new TypeError("ReadableStreamDefaultReader released its lock"));
    stopWatchingClosed(closed);
    stream.reader = reader.stream = null;
    errorReads(reader, new TypeError("ReadableStreamDefaultReader released its lock"));
  };
  const readSteps = (reader, request, next, allowed) => {
    const stream = reader.stream;
    stream.disturbed = true;
    checkBodyAbort(stream);
    if (stream.state === "closed") {
      if (request.closeTee !== undefined) return request.closeTee(next);
      finishRead(request);
      return next;
    }
    if (stream.state === "errored") {
      failRead(request, stream.error);
      return next;
    }
    if (stream.chunks.first === null) {
      append(reader.requests, request);
      // A tee's pending upstream read can outlive all of its current waiters.
      // Keep its unstarted pull across start, a prior pull, and an idle gap.
      if (guardedTeeRead(request)) stream.pullPending = true;
      return callPullIfNeeded(stream, next, allowed);
    }
    const entry = take(stream.chunks);
    const signal = stream.signal;
    stream.totalSize -= entry.size;
    if (stream.totalSize < 0) stream.totalSize = 0;
    const deliver = work((tail) => {
      giveChunk(stream, request, entry.chunk, entry.representation, signal);
      return tail;
    }, next);
    if (stream.closeRequested && stream.chunks.first === null) {
      finishAlgorithms(stream);
      return closeStream(stream, deliver);
    }
    return callPullIfNeeded(stream, deliver, allowed);
  };
  const read = (reader, request) => runWork(readSteps(reader, request, null));

  const canResumePull = (stream) =>
    stream.pullPending && stream.started && !stream.pulling && canEnqueue(stream);

  const resumeTee = (reader, request, next, allowed) => {
    while (firstRequest(reader) === request) {
      const stream = reader.stream;
      if (stream.chunks.first !== null) {
        take(reader.requests);
        return readSteps(reader, request, next, allowed);
      }
      if (canResumePull(stream)) return callPullIfNeeded(stream, next, allowed);
      // A downstream tee can already be waiting on another tee. Reuse each
      // posted read until reaching a buffered chunk or an unstarted pull.
      const branch = stream.teeBranch;
      if (branch === null) break;
      reader = branch.tee.reader;
      request = branch.tee.request;
    }
    return next;
  };

  const resumeBody = (reader, cell) => {
    if (!bodyDemand(cell)) return;
    const stream = reader.stream;
    if (canResumePull(stream)) {
      runWork(callPullIfNeeded(stream, null, cell));
    } else if (stream.teeBranch !== null) {
      const tee = stream.teeBranch.tee;
      runWork(resumeTee(tee.reader, tee.request, null, cell));
    }
  };

  const initialize = (object, highWaterMark, size, start, pull, cancel, teeBranch = null) => {
    const controller = create(ReadableStreamDefaultController.prototype);
    const stream = {
      __proto__: null, controller, state: "readable", error: undefined, reader: null, disturbed: false,
      started: false, pulling: false, pullPending: false, closeRequested: false,
      chunks: queue(), totalSize: 0, highWaterMark, size, pull, cancel, teeBranch,
      signal: undefined, observer: null, onError: undefined,
      errorDelivery: null, abortBranch: null,
    };
    weakSet(streams, object, stream);
    weakSet(controllers, controller, stream);
    const result = start?.(controller);
    react(resolved(result), () => {
      stream.started = true;
      runWork(callPullIfNeeded(stream, null));
    }, (error) => errorStream(stream, error));
    return stream;
  };

  const watchUnread = (stream, signal) => {
    if (signal === undefined) return;
    stream.signal = signal;
    stream.observer = watchBody(signal, stream, abortUnreadBody);
  };

  const tee = (stream, copy = false) => {
    const reader = acquireReader(stream);
    const canceled = capability();
    const objects = [create(ReadableStream.prototype), create(ReadableStream.prototype)];
    const branches = [
      { __proto__: null, state: null, tee: null, canceled: false, aborted: false, reason: undefined },
      { __proto__: null, state: null, tee: null, canceled: false, aborted: false, reason: undefined },
    ];
    let reading = false;
    let readAgain = false;
    let cloneEnded = false;
    const request = {
      __proto__: null,
      tee: null,
      chunk(chunk, representation) {
        if (copy && representation === "fixed") chunk.shared = true;
        if (copy && representation === undefined) {
          try {
            const bytes = snapshotBytes(chunk);
            if (bytes !== null) {
              chunk = bytes;
              representation = "snapshot";
            }
          } catch (error) {
            errorStream(branches[0].state, error);
            errorStream(branches[1].state, error);
            reading = false;
            canceled.resolve(undefined);
            return;
          }
        }
        reserve(() => {
          readAgain = false;
          for (let i = 0; i < branches.length; i++) {
            const branch = branches[i];
            if (!branch.canceled) enqueueController(branch.state, chunk, representation);
          }
          reading = false;
          if (copy && stream.state === "closed") runWork(request.closeTee(null));
          else if (readAgain) runWork(pull(null, null));
        });
      },
      closeTee(next) {
        if (cloneEnded) return next;
        cloneEnded = copy;
        reading = false;
        const finish = work((tail) => {
          if (!branches[0].canceled || !branches[1].canceled) canceled.resolve(undefined);
          return tail;
        }, next);
        const second = work((tail) => closeBranch(branches[1], tail), finish);
        return work((tail) => closeBranch(branches[0], tail), second);
      },
      error() { reading = false; },
    };
    const closeBranch = (branch, next) => {
      if (branch.canceled || (copy && checkBodyAbort(branch.state) !== undefined)) return next;
      return closeController(branch.state, next);
    };
    const pull = (next, demand) => {
      if (cloneEnded) return next;
      if (reading) {
        if (demand === null) {
          state.independent = true;
          readAgain = true;
        }
        // A dormant upstream read can now be supplied or pull on the new demand.
        if (firstRequest(reader) === request) {
          return work((tail) => resumeTee(reader, request, tail, demand), next);
        }
        return next;
      }
      reading = true;
      state.independent = demand === null;
      return work((tail) => readSteps(reader, request, tail, demand), next);
    };
    const state = { __proto__: null, stream, branches, canceled, pull, reader, request, copy, independent: false };
    request.tee = state;
    for (let i = 0; i < branches.length; i++) {
      const branch = branches[i];
      branch.tee = state;
      // Public tee uses the Streams default high water mark and size. Body branches
      // wait for a reader so an unread clone does not start collecting its source.
      branch.state = initialize(objects[i], copy ? 0 : 1,
        undefined, undefined, undefined, undefined, branch);
      if (copy) watchUnread(branch.state, stream.signal);
    }
    react(reader.closed.promise, () => {
      // A clone does not prefetch another chunk to observe EOF. If a read is
      // active, its last chunk must reach the branches before closing them.
      if (copy && !reading) runWork(request.closeTee(null));
    }, (error) => {
      errorStream(branches[0].state, error);
      errorStream(branches[1].state, error);
      if (!branches[0].canceled || !branches[1].canceled) canceled.resolve(undefined);
    });
    return objects;
  };

  const result = (value, done) => ({ value, done });
  const nextSteps = (iterator) => {
    const reader = iterator.reader;
    if (iterator.finished || reader.stream === null) {
      iterator.finished = true;
      return resolved(result(undefined, true));
    }
    const next = capability();
    read(reader, {
      __proto__: null,
      chunk(value) { next.resolve(value); },
      close() {
        releaseReader(reader);
        next.resolve(endOfIteration);
      },
      error(reason) {
        releaseReader(reader);
        next.reject(reason);
      },
    });
    return react(next.promise, (value) => {
      iterator.ongoing = null;
      if (value === endOfIteration) {
        iterator.finished = true;
        return result(undefined, true);
      }
      return result(value, false);
    }, (error) => {
      iterator.ongoing = null;
      iterator.finished = true;
      throw error;
    });
  };
  const returnSteps = (iterator, value) => {
    const reader = iterator.reader;
    if (iterator.finished || reader.stream === null) {
      iterator.finished = true;
      return resolved(result(value, true));
    }
    iterator.finished = true;
    if (iterator.preventCancel) {
      releaseReader(reader);
      return resolved(undefined);
    }
    const completion = cancelStream(reader.stream, value);
    releaseReader(reader);
    return completion;
  };
  const iterate = (iterator, steps) => {
    const previous = iterator.ongoing;
    if (previous === null) {
      // Web IDL publishes this Promise after the steps have run. A synchronous
      // callback can reenter here and must be able to run its own steps.
      iterator.ongoing = steps();
    } else {
      const settled = () => adopt(steps());
      iterator.ongoing = react(previous, settled, settled);
    }
    return iterator.ongoing;
  };
  const streamIteratorPrototype = {
    next() {
      const iterator = weakGet(iterators, this);
      if (iterator === undefined) return rejected(new TypeError("invalid ReadableStream iterator receiver"));
      return iterate(iterator, () => nextSteps(iterator));
    },
    return(value) {
      const iterator = weakGet(iterators, this);
      if (iterator === undefined) return rejected(new TypeError("invalid ReadableStream iterator receiver"));
      return react(iterate(iterator, () => returnSteps(iterator, value)), () => result(value, true));
    },
  };
  setPrototypeOf(streamIteratorPrototype, asyncIteratorPrototype);
  defineProperty(streamIteratorPrototype, toStringTag, {
    __proto__: null, value: "ReadableStream AsyncIterator", configurable: true,
  });

  const dictionary = (value, name) => {
    if (value != null && !isObject(value)) throw new TypeError(`${name} must be an object`);
    return value;
  };
  const callback = (value, name) => {
    if (value !== undefined && typeof value !== "function") throw new TypeError(`${name} must be callable`);
    return value;
  };
  const sourceAlgorithm = (source, method, promise = false) => {
    if (method === undefined) return undefined;
    if (!promise) return (arg) => apply(method, source, [arg]);
    return (arg) => {
      let value;
      try {
        value = apply(method, source, [arg]);
      } catch (error) {
        // Web IDL turns an abrupt callback into a rejection, then converts it to
        // the callback's Promise return type. Preserve the adoption job as well.
        value = adoptRejection(error);
      }
      return resolved(value);
    };
  };

  const streamConstructor = class ReadableStream {
    get locked() { return currentReader(streamOf(this)) !== null; }
    cancel(reason = undefined) {
      const stream = weakGet(streams, this);
      if (stream === undefined) return rejected(new TypeError("invalid ReadableStream receiver"));
      if (currentReader(stream) !== null) return rejected(new TypeError("ReadableStream is locked"));
      return cancelStream(stream, reason);
    }
    getReader(options = undefined) {
      const stream = streamOf(this);
      const mode = dictionary(options, "ReadableStreamGetReaderOptions")?.mode;
      if (mode !== undefined) {
        if (`${mode}` !== "byob") throw new TypeError("invalid ReadableStream reader mode");
        throw new TypeError("ReadableStream BYOB readers are not supported");
      }
      const reader = create(ReadableStreamDefaultReader.prototype);
      weakSet(readers, reader, acquireReader(stream));
      return reader;
    }
    pipeTo(_destination) {
      const stream = weakGet(streams, this);
      if (stream === undefined) return rejected(new TypeError("invalid ReadableStream receiver"));
      return rejected(new TypeError("ReadableStream.pipeTo requires WritableStream support"));
    }
    pipeThrough(_transform) {
      streamOf(this);
      throw new TypeError("ReadableStream.pipeThrough requires WritableStream support");
    }
    tee() { return tee(streamOf(this)); }
    values(options = undefined) {
      const stream = streamOf(this);
      const preventCancel = !!dictionary(options, "ReadableStreamIteratorOptions")?.preventCancel;
      const object = create(streamIteratorPrototype);
      weakSet(iterators, object, {
        __proto__: null, reader: acquireReader(stream), preventCancel, ongoing: null, finished: false,
      });
      return object;
    }
  };
  const ReadableStream = new Proxy(streamConstructor, {
    __proto__: null,
    construct(_target, args, newTarget) {
      const source = args.length > 0 ? args[0] : undefined;
      if (source !== undefined && !isObject(source)) throw new TypeError("underlyingSource must be an object");
      // IDL converts strategy before construction. UnderlyingSource is a dictionary
      // conversion in the construction steps so callbacks can retain their receiver.
      const strategy = dictionary(args.length > 1 ? args[1] : undefined, "QueuingStrategy");
      const mark = strategy?.highWaterMark;
      const highWaterMark = mark === undefined ? undefined : +mark;
      const size = callback(strategy?.size, "QueuingStrategy.size");
      const object = create(interfacePrototype(newTarget, streamConstructor.prototype));
      // Dictionary members are read in lexicographic order.
      const autoAllocate = source?.autoAllocateChunkSize;
      if (autoAllocate !== undefined) {
        const bytes = trunc(+autoAllocate);
        // Web IDL restricts EnforceRange on unsigned long long to safe integers.
        if (!isSafeInteger(bytes) || bytes < 0) {
          throw new TypeError("invalid ReadableStream autoAllocateChunkSize");
        }
      }
      const cancel = callback(source?.cancel, "UnderlyingSource.cancel");
      const pull = callback(source?.pull, "UnderlyingSource.pull");
      const start = callback(source?.start, "UnderlyingSource.start");
      const type = source?.type;
      if (type !== undefined) {
        if (`${type}` !== "bytes") throw new TypeError("invalid ReadableStream source type");
        if (size !== undefined) throw new RangeError("a byte stream cannot have a size callback");
      }
      if (highWaterMark !== undefined && (highWaterMark !== highWaterMark || highWaterMark < 0)) {
        throw new RangeError("invalid ReadableStream highWaterMark");
      }
      if (type !== undefined) throw new TypeError("ReadableStream byte sources are not supported");
      // Streams uses one as the high water mark of a default stream with no strategy.
      initialize(object, highWaterMark ?? 1, size, sourceAlgorithm(source, start),
        sourceAlgorithm(source, pull, true), sourceAlgorithm(source, cancel, true));
      return object;
    },
  });

  const readerConstructor = class ReadableStreamDefaultReader {
    constructor(_stream) {}
    get closed() {
      const reader = weakGet(readers, this);
      if (reader === undefined) return rejected(new TypeError("invalid ReadableStreamDefaultReader receiver"));
      const closed = reader.closed;
      watchClosed(reader, closed);
      return closed.promise;
    }
    cancel(reason = undefined) {
      const reader = weakGet(readers, this);
      if (reader === undefined) return rejected(new TypeError("invalid ReadableStreamDefaultReader receiver"));
      if (reader.stream === null) return rejected(new TypeError("ReadableStreamDefaultReader has no stream"));
      return cancelStream(reader.stream, reason);
    }
    read() {
      const reader = weakGet(readers, this);
      if (reader === undefined) return rejected(new TypeError("invalid ReadableStreamDefaultReader receiver"));
      if (reader.stream === null) return rejected(new TypeError("ReadableStreamDefaultReader has no stream"));
      const readResult = capability();
      read(reader, {
        __proto__: null,
        chunk(value) { readResult.resolve({ done: false, value }); },
        close() { readResult.resolve({ done: true, value: undefined }); },
        error: readResult.reject,
      });
      return readResult.promise;
    }
    releaseLock() { releaseReader(readerOf(this)); }
  };
  const ReadableStreamDefaultReader = new Proxy(readerConstructor, {
    __proto__: null,
    construct(_target, args, newTarget) {
      const stream = streamOf(args.length > 0 ? args[0] : undefined);
      const object = create(interfacePrototype(newTarget, readerConstructor.prototype));
      weakSet(readers, object, acquireReader(stream));
      return object;
    },
  });

  const controllerConstructor = class ReadableStreamDefaultController {
    get desiredSize() { return desiredSize(controllerOf(this)); }
    close() {
      const stream = controllerOf(this);
      if (!canEnqueue(stream)) throw new TypeError("ReadableStream controller cannot close this stream");
      runWork(closeController(stream, null));
    }
    enqueue(chunk = undefined) {
      const stream = controllerOf(this);
      if (!canEnqueue(stream)) throw new TypeError("ReadableStream controller cannot enqueue into this stream");
      enqueueController(stream, chunk);
    }
    error(reason = undefined) { errorStream(controllerOf(this), reason); }
  };
  const ReadableStreamDefaultController = new Proxy(controllerConstructor, {
    __proto__: null,
    construct() { throw new TypeError("ReadableStreamDefaultController cannot be constructed directly"); },
  });

  const expose = (constructor, name) => {
    const prototype = constructor.prototype;
    defineProperty(prototype, "constructor", { __proto__: null, value: constructor });
    const keys = ownKeys(prototype);
    for (let i = 0; i < keys.length; i++) {
      if (keys[i] !== "constructor") defineProperty(prototype, keys[i], { __proto__: null, enumerable: true });
    }
    defineProperty(prototype, toStringTag, { __proto__: null, value: name, configurable: true });
  };
  expose(ReadableStream, "ReadableStream");
  expose(ReadableStreamDefaultReader, "ReadableStreamDefaultReader");
  expose(ReadableStreamDefaultController, "ReadableStreamDefaultController");
  defineProperty(ReadableStream.prototype, asyncIterator, {
    __proto__: null, value: ReadableStream.prototype.values, writable: true, configurable: true,
  });

  const makeBodySource = (pull, cancel, onError) => {
    const object = create(ReadableStream.prototype);
    const stream = initialize(object, 0, undefined, undefined,
      pull === undefined ? undefined : () => { pull(); return resolved(undefined); },
      cancel === undefined ? undefined : (reason) => { cancel(reason); return resolved(undefined); });
    stream.onError = onError;
    return {
      __proto__: null, object,
      watch(signal) { watchUnread(stream, signal); },
      enqueueText(text) { enqueueController(stream, text, "text"); },
      enqueueFixed(chunk) { enqueueController(stream, chunk, "fixed"); },
      close() { runWork(closeController(stream, null)); },
      error(reason) { errorStream(stream, reason); },
    };
  };
  const bodyStreams = freeze({
    __proto__: null,
    has(object) { return weakGet(streams, object) !== undefined; },
    disturbed(object) { return streamOf(object).disturbed; },
    check(object) {
      const stream = streamOf(object);
      if (currentReader(stream) !== null || stream.disturbed) throw new TypeError("the body has already been used");
    },
    tee(object) { return tee(streamOf(object), true); },
    makeSource: makeBodySource,
    acquire(object, cell) { return acquireReader(streamOf(object), cell); },
    disturb(object) { streamOf(object).disturbed = true; },
    release: releaseReader,
    cancel(reader, reason) { markPromiseHandled(cancelStream(reader.stream, reason)); },
    read,
    readBody(reader, cell) {
      runWork(readSteps(reader, { __proto__: null, cell }, null, cell));
    },
    resumeBody,
  });
  return freeze({
    __proto__: null, ReadableStream, ReadableStreamDefaultReader, ReadableStreamDefaultController, bodyStreams,
  });
});
