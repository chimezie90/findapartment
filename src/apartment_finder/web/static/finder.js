// A small, local search language. Only structured filters go to the server.
const examples = {
    rent: 'Copenhagen under $2400, 3 rooms, prefer Østerbro, avoid sublet',
    buy: 'Electric automatic under 200k, 2020 or newer, prefer Volvo',
    lease: 'Under 4000 kr, max 15000 down, operational, prefer BMW',
    home: 'Villa under 5m, at least 120 sqm, prefer Hvidovre'
};

function interpret(message, mode) {
    const rental = mode === 'rent';
    const car = mode === 'buy' || mode === 'lease';
    const changes = {};
    const unknown = [];
    function set(key, value) { changes[key] = String(value); }
    function term(key, value) {
        if (value.length > 60) unknown.push(value);
        else (changes[key] ||= []).push(value);
    }
    const input = message.trim().toLowerCase().replace(/[.!?]+$/, '')
        .replace(/(\d)[,.](?=\d{3}\b)/g, '$1')
        .replace(/\bi (prefer|require|avoid)\b/g, '$1')
        .replace(/\bno more than\b/g, 'under')
        .replace(/\b(\d{4}) and newer\b/g, '$1 or newer')
        .replace(/\b(\d+)[ -](room|bedroom)\b/g, '$1 $2')
        .replace(/\s+(?=(?:prefer|avoid|require|without|with|must have)\s)/g, ',')
        .replace(/\b(?:make it|change (?:my |the )?budget to) (?=[$\d])/g, 'under ');
    for (let part of input.split(/\s*(?:[,;]|\band\b|\bbut\b)\s*/)) {
        part = part.replace(/^(?:actually |please )?((?:i |i'm )?(?:want|need|am looking for|looking for)|show me|find me)\s+/, '')
            .replace(/^(?:a|an|actually) /, '');
        if (!part) continue;
        part = part.replace(/^with (?=(?:at least |min )?\d)/, '');
        if (car) part = part.replace(/^only (?=electric|petrol|diesel|manual|automatic)/, '');
        const keyword = part.match(/^(prefer|more like|avoid|exclude|no|must have|require|only|with|without)\s+(.+)$/);
        if (keyword) {
            const key = /^(prefer|more like)$/.test(keyword[1]) ? 'prefer'
                : /^(avoid|exclude|no|without)$/.test(keyword[1]) ? 'avoid' : 'require';
            if (/\b(?:under|below|max|budget)\s/.test(keyword[2])) unknown.push(part);
            else {
                const value = keyword[2].replace(/^(?:a|an) /, '');
                term(key, value);
            }
            continue;
        }
        function take(pattern, apply) {
            part = part.replace(pattern, (...args) => { apply(...args); return ' '; });
        }
        if (car) {
            take(/\b(electric|diesel|petrol)\b/, fuel => set('fuel', fuel[0].toUpperCase() + fuel.slice(1)));
            take(/\b(automatic|manual)\b/, value => set('gearbox', value));
            take(/\b(?:from |since |at least )((?:19[5-9]|20\d)\d)\b/, (_, n) => set('minYear', n));
            take(/\b((?:19[5-9]|20\d)\d)(?:\+| or newer)/, (_, n) => set('minYear', n));
            take(/\b(?:under |max |up to )?(\d+)(k?)\s*km\b/, (_, n, k) => set('maxKm', n * (k ? 1000 : 1)));
            if (mode === 'lease') {
                take(/\b(operational|financial)\b/, v => set('leaseKind', v));
                take(/\b(?:max |under )?(\d+)(k?)\s*(?:kr\.? )?down\b/, (_, n, k) => set('maxDown', n * (k ? 1000 : 1)));
            } else take(/\b(private|dealer)\b/, v => set('seller', v));
        } else {
            take(/\b(?:at least |min )?(\d{1,2})\+?\s*(?:rooms?|beds?|bedrooms?)\b/, (_, n) => set(rental ? 'roomsFilter' : 'minRooms', n));
            take(/\b(?:at least |min )?(\d+)\+?\s*(?:sqm|m2|m²|sq m)/, (_, n) => set(rental ? 'minSizeFilter' : 'minSqm', n));
            if (rental) {
                take(/\b(?:in )?(copenhagen|berlin|new york city|los angeles|lisbon|dubai|bali|sri lanka|nyc)\b/,
                    (_, city) => set('cityFilter', city === 'nyc' ? 'New York City' : city.replace(/\b\w/g, c => c.toUpperCase())));
            } else {
                take(/\b(villa flat|flat|villa|terraced house|apartment)\b/, v => set('type', {
                    'villa flat': 'villa_flat', 'terraced house': 'terraced', apartment: 'flat'
                }[v] || v));
                take(/\b(?:in|postcode) (\d{4})\b/, (_, code) => set('postcode', code));
            }
        }
        take(/\b(?:under|up to|max(?:imum)?|budget(?: of)?|below)\s*(\$|dkk |usd )?(\d+(?:\.\d+)?)([km]?)\s*(kr\.?|dkk|usd)?(?![\w.])/,
            (raw, prefix, amount, unit, suffix) => {
                const dkk = /kr|dkk/.test(raw);
                const price = Math.round(amount * ({k: 1000, m: 1000000}[unit] || 1));
                if (!price || price > (car ? 1e8 : 1e9) || (!rental && /usd|\$/.test(raw)) || (rental && dkk && changes.cityFilter && changes.cityFilter !== 'Copenhagen')) {
                    unknown.push(raw);
                } else {
                    // All three Copenhagen adapters store rent at $0.14 per kr.
                    if (rental && dkk) set('cityFilter', 'Copenhagen');
                    set(rental ? 'maxPriceFilter' : 'maxPrice', rental && dkk ? Math.round(price * 0.14 * 100) / 100 : price);
                }
            });
        take(/\b(cheapest|newest|lowest price|best match)\b/, v => {
            if (v === 'best match' && !rental) unknown.push(v);
            else set(rental ? 'sortBy' : 'sort', v === 'best match' ? 'score-desc' :
                v === 'newest' ? (rental ? 'date-desc' : 'newest') : 'price-asc');
        });
        part = part.replace(/\b(?:please|cars?|apartments?|homes?|first|per month)\b/g, '').trim();
        if (car && /^(?:audi|bmw|byd|citroën|ford|honda|hyundai|kia|mazda|mercedes|nissan|peugeot|polestar|renault|skoda|tesla|toyota|volkswagen|volvo|vw)\b/.test(part)) {
            term('require', part.replace(/\s+/g, ' '));
        } else if (!car && /^in [\p{L} -]+$/u.test(part)) {
            term('require', part.slice(3).trim());
        } else if (part) unknown.push(part);
    }
    return {changes, unknown};
}

function mountFinder(mode, refresh) {
    const form = document.getElementById('finder');
    const input = form.querySelector('input');
    const reply = form.querySelector('output');
    const chips = form.querySelector('div');
    let profile = {};
    const storageKey = () => 'finder.v1.' + mode;
    const terms = ['prefer', 'require', 'avoid'];
    const field = key => document.getElementById(key);
    const labels = {
        maxPriceFilter: 'Max $/mo', maxPrice: 'Max kr', maxDown: 'Max down kr',
        maxKm: 'Max km', minYear: 'From', minSizeFilter: 'Min m²', minSqm: 'Min m²',
        roomsFilter: 'Min rooms', minRooms: 'Min rooms', cityFilter: 'City', sortBy: 'Sort'
    };
    function draw() {
        chips.replaceChildren();
        for (const [key, values] of Object.entries(profile)) {
            for (const value of [values].flat()) {
                const button = document.createElement('button');
                button.type = 'button';
                button.textContent = (labels[key] || key) + ' ' + value + ' ×';
                button.onclick = () => {
                    if (terms.includes(key)) {
                        profile[key] = profile[key].filter(v => v !== value);
                        if (!profile[key].length) delete profile[key];
                    } else {
                        field(key).value = field(key).dataset.original;
                        delete profile[key];
                    }
                    save('Removed.'); refresh();
                };
                chips.append(button);
            }
        }
    }
    function save(message) {
        draw();
        try {
            localStorage.setItem(storageKey(), JSON.stringify(profile));
            reply.textContent = message;
        } catch { reply.textContent = 'Changes apply only until you reload this page.'; }
    }
    function apply() {
        for (const [key, value] of Object.entries(profile)) {
            if (terms.includes(key)) continue;
            const node = field(key);
            node.dataset.original ??= node.value;
            if (node.options && !Array.from(node.options).some(o => o.value === value)) {
                node.add(new Option(value, value));
            }
            node.value = value;
        }
        draw();
    }
    function clear() {
        for (const key of Object.keys(profile)) {
            if (!terms.includes(key)) field(key).value = field(key).dataset.original;
        }
        profile = {};
    }
    function restore(nextMode) {
        clear();
        mode = nextMode;
        input.value = '';
        input.placeholder = examples[mode];
        reply.textContent = 'Try “' + examples[mode] + '”. Saved in this browser.';
        try { profile = JSON.parse(localStorage.getItem(storageKey())) || {}; }
        catch { profile = {}; }
        apply();
    }
    form.onsubmit = event => {
        event.preventDefault();
        const message = input.value.trim();
        if (/^(reset|clear|start over)$/i.test(message)) {
            clear(); save('Cleared this search.'); input.value = ''; refresh(); return;
        }
        const {changes, unknown} = interpret(message, mode);
        for (const key of terms) {
            for (const value of changes[key] || []) {
                if (terms.some(other => other !== key && changes[other]?.includes(value))) {
                    reply.textContent = 'Choose one rule for “' + value + '”. Nothing changed.';
                    return;
                }
            }
        }
        if (!Object.keys(changes).length || unknown.length) {
            reply.textContent = 'Nothing changed. Try “prefer”, “require” or “avoid” before a keyword, or “' + examples[mode] + '”.';
            return;
        }
        const incoming = {...changes};
        for (const key of terms) {
            if (!changes[key]) continue;
            changes[key] = [...new Set([...(profile[key] || []), ...changes[key]])];
            if (changes[key].length > 6) {
                reply.textContent = 'Remove a keyword first. Each group can hold six.'; return;
            }
        }
        // A follow-up such as “avoid diesel” replaces an earlier “prefer diesel”.
        for (const key of terms) {
            if (!incoming[key]) continue;
            for (const other of terms) {
                if (other === key) continue;
                const current = changes[other] || profile[other] || [];
                changes[other] = current.filter(v => !incoming[key].includes(v));
            }
        }
        Object.assign(profile, changes);
        for (const key of terms) if (!profile[key]?.length) delete profile[key];
        apply(); save('Search updated. Remove a chip or type “reset” to clear.');
        input.value = ''; refresh();
    };
    document.addEventListener('change', event => {
        const key = event.target.id;
        if (Object.hasOwn(profile, key) && !terms.includes(key)) {
            if (event.target.value) profile[key] = event.target.value;
            else delete profile[key];
            save('Updated your saved filters.');
        }
    });
    restore(mode);
    return {
        restore, apply,
        query(params) {
            for (const key of terms) for (const value of profile[key] || []) params.append(key, value);
        },
        reason(...fields) {
            const text = fields.join(' ').toLowerCase();
            const hits = (profile.prefer || []).filter(t => text.includes(t));
            return hits.length ? 'Matches ' + hits.join(', ') : '';
        }
    };
}
if (typeof module !== 'undefined') module.exports = { interpret, mountFinder };
