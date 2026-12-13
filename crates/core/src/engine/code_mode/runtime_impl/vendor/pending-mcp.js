// Pending namespaces expose routing handles, never fabricated tool schemas.
(function () {
  let declared = [];
  let active = new Set();
  const fold = value => value.toLowerCase().replace(/[^a-z0-9_$]/g, '_');
  const parts = value => value.split('__').map(fold);
  const starts = (value, prefix) => prefix.every((part, index) => value[index] === part);
  const make = prefix => {
    const path = parts(prefix);
    const candidates = declared.filter(name => starts(path, parts(name)))
      .sort((a, b) => parts(b).length - parts(a).length);
    const length = candidates.length ? parts(candidates[0]).length : 0;
    const exact = candidates.find(name => parts(name).length === length && (prefix === name || prefix.startsWith(name + '__')));
    if (!exact && candidates.length > 1 && parts(candidates[0]).length === parts(candidates[1]).length) return undefined;
    const namespace = exact || candidates[0];
    const related = namespace || declared.some(name => starts(parts(name), path));
    if (!related) return undefined;
    const target = namespace && path.length > parts(namespace).length
      ? args => __klausInvokePendingMcp([namespace + '__' + prefix.split('__').slice(parts(namespace).length).join('__'), args ?? {}])
      : () => { throw new Error(prefix + ' is a namespace; call a tool under it.'); };
    return new Proxy(target, {
      get(_target, key) {
        if (typeof key !== 'string' || key === 'then' || key === 'toJSON') return undefined;
        return make(prefix + '__' + key);
      },
    });
  };
  const install = (names, toolNames) => {
    const previous = active;
    declared = names;
    active = new Set();
    const roots = new Set();
    for (const name of names) {
      const segments = name.split('__');
      for (let n = 1; n <= segments.length; n++) roots.add(segments.slice(0, n).join('__'));
    }
    for (const name of roots) {
      const key = name.replace(/[^A-Za-z0-9_$]/g, '_');
      if (toolNames.includes(key)) continue;
      if (!(key in globalThis) || previous.has(key)) {
        globalThis[key] = make(key);
        active.add(key);
      }
    }
    for (const key of previous) {
      if (!active.has(key) && !toolNames.includes(key)) delete globalThis[key];
    }
  };
  Object.defineProperty(globalThis, '__klausInstallPendingMcp', { value: install, configurable: true, enumerable: false });
})();
