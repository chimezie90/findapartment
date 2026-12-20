const test = require('node:test');
const assert = require('node:assert/strict');
const {interpret} = require('../src/apartment_finder/web/static/finder.js');

test('rental budget, rooms, neighborhood and exclusions', () => {
    assert.deepEqual(interpret('Copenhagen under $2,400, 3 rooms, I prefer Østerbro, avoid sublet', 'rent'), {
        changes: {cityFilter: 'Copenhagen', maxPriceFilter: '2400', roomsFilter: '3',
                  prefer: ['østerbro'], avoid: ['sublet']}, unknown: []
    });
    assert.deepEqual(interpret('Under 15.000 kr with a balcony', 'rent'), {
        changes: {cityFilter: 'Copenhagen', maxPriceFilter: '2100', require: ['balcony']}, unknown: []
    });
    assert.deepEqual(interpret('Actually make it $2100', 'rent').changes, {maxPriceFilter: '2100'});
});

test('vehicle price is distinct from mileage, model year and down payment', () => {
    assert.deepEqual(interpret('Show me an electric Volvo under 220k, 2020 or newer, max 75k km', 'buy'), {
        changes: {fuel: 'Electric', require: ['volvo'], maxPrice: '220000', minYear: '2020', maxKm: '75000'},
        unknown: []
    });
    assert.deepEqual(interpret('Under 4000 kr, max 15000 down, operational', 'lease'), {
        changes: {maxPrice: '4000', maxDown: '15000', leaseKind: 'operational'}, unknown: []
    });
});

test('home searches recognize location, size, price and property type', () => {
    assert.deepEqual(interpret('Villa in Gentofte under 5.2m, at least 120 sqm', 'home'), {
        changes: {type: 'villa', require: ['gentofte'], maxPrice: '5200000', minSqm: '120'}, unknown: []
    });
});

test('unhandled requests and unsupported currencies are flagged', () => {
    assert.ok(interpret('under 150k, 15 minutes from work', 'buy').unknown.length);
    assert.ok(interpret('under $20000', 'buy').unknown.length);
});
