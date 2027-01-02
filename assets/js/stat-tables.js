// Stat tables for the League, Player Career, Team, All-time leaders, All-time peaks and Player Snapshot pages.
//
// Every stat column is defined once below (label, hover text, number format, colour scale). The
// Data menu picks a view (Overall, On-ball, Space, Crash, Connect, Transition, Scoring, Playmaking, Volume), and each view is a list of
// column groups. A page supplies the columns that lead the table (Rk / Player / Tm / G and so on)
// and the rows to show; draw() rebuilds the header and the table from those.
//
// Data (all written by scripts/site/build_site_data.py; numbers already rounded to what we show):
//   BucketsTables.loadCSV(done, type, opts)       every season (All-time leaders); opts.shotChart adds the
//                                                 shooting columns
//   BucketsTables.loadPlayer(player, done, type, fail)  one player's seasons (Player page's Career tab);
//                                                 fail runs if the file doesn't load
//   BucketsTables.loadIndex(done, type)           the seasons, and each player's seasons (menus)
//   BucketsTables.loadSeason(season, done, opts)  one season; opts.shotChart adds the shot chart columns,
//                                                 opts.type the season type
//   BucketsTables.loadPeaks(done, type)           the All-time peaks file (both season types; scripts/site/build_peaks.py)
// type is 'regular' (the default), 'playoffs' or 'title' (TYPES); each has its own files. 'title' is the
// regular season against the title baseline (scripts/calculate/title_baseline.py): its own rPC files and colour
// scales, the regular season's shooting, index and similar seasons. Each loader also loads that type's colour
// scales (colour-ranges.json) before calling done.
//   BucketsTables.typeMenus(type, change, sel)    the Season type and Baseline menus (see typeMenus)
//   var t = BucketsTables.create({ el, lead, rows, rank, sort, shooting, spans })  shooting: the views of a
//                                                 context with shots end with its shooting columns (SHOOTING);
//                                                 the rows need the shot chart's columns. spans: rows are spans
//                                                 of seasons (All-time peaks), for the note under the table
//   BucketsTables.hasShooting(view)               whether a view has shooting columns (on such a page)
//   t.draw(view, unit)                            view: a key of VIEWS ('overall', 'onball', 'space', 'crash', 'connect', 'transition', 'scoring', 'playmaking', 'volume')
//   t.search(text)                                filter rows (League page search box)
//   BucketsTables.shortNames()                    on a phone, short names for menu choices that have one (data-short)
//   BucketsTables.fitHeads()                      size the menus in a page heading (select.head-select) to their choice
//   BucketsTables.headPicker(input, names, pick)  a page heading you can type a name into (player page)
//   BucketsTables.snapshot(el, row, unit)         the Player Snapshot's table (see SNAPSHOT)
//   BucketsTables.overview(el, row, unit, type)   the Player Snapshot's overview card (see OVERVIEW)
//   BucketsTables.similar(el, row, type)          the Player Snapshot's most similar seasons
//   BucketsTables.savePicture(el, name, link)     save element el as a PNG (html2canvas)
//   BucketsTables.shortURL(name, season, type)    a player-season's short address (p.html)
//   BucketsTables.findPlayer(name, players)       the index's spelling of a player's name or short name
(function ($) {
	'use strict';

	var SUFFIX = { 'per game': '/g', 'per 36 minutes': '/36', 'per 75 possessions': '/75' };

	// Colour scales come from colour-ranges.json: for each CSV column, its 2nd and 98th percentile
	// over player-seasons with 1,000+ possessions in every season (300+ for the playoffs, which have
	// their own scales), so a colour means the same thing on every page and a few extreme seasons don't
	// wash out the rest. Values beyond those get the end
	// colour. Worked out by scripts/site/build_site_data.py.
	var DATA = 'assets/data/';
	// The article that explains the title-team baseline (typeMenus): a small "?" beside each Baseline menu
	// links to it, and on a phone, where the row has no room for it, a last choice in the menu. Empty: neither
	// (until the article is published)
	var BASELINE_ARTICLE = 'raising%20the%20ceiling.html';
	var RANGES = null;
	// The league's shooting averages each season (site/league-shooting.json, scripts/site/league_shooting.py):
	// {season: {FGA or FTA column: attempts per play in its context, percentage column: the league's}}
	var LEAGUE = null;

	// Season types. The playoffs' files end in "-playoffs". minPoss: the colour scales' minimum, which
	// is also the League table's; snapshotPoss: the Player Snapshot menus' minimum, which is also the
	// Team and Player Career tables' (scripts/site/build_site_data.py). The playoffs' are lower because
	// a playoff run is a fraction of a season.
	// base: the suffix of the files that don't depend on the baseline (shooting, index, similar seasons)
	var TYPES = {
		regular:  { sfx: '',          base: '',          label: 'Regular season', minPoss: 1000, snapshotPoss: 600 },
		playoffs: { sfx: '-playoffs', base: '-playoffs', label: 'Playoffs',       minPoss: 300,  snapshotPoss: 150 },
		title:    { sfx: '-title',    base: '',          label: 'Regular season', minPoss: 1000, snapshotPoss: 600 }
	};
	function typeOf(t) { return t === 'playoffs' || t === 'title' ? t : 'regular'; }

	var ORANGE = [204, 102, 0], WHITE = [255, 255, 255], GREEN = [0, 102, 34];


	/* ------------------------------------------------------------------ *
	 *  Reading values                                                     *
	 * ------------------------------------------------------------------ */

	function num(row, key) {
		var v = row[key];
		if (v == null || v === '') return null;
		v = parseFloat(String(v).replace('%', ''));
		return isNaN(v) ? null : v;
	}

	// The CSV column a stat reads: key is a column name, or a function of the unit suffix for a
	// column that comes in /g, /36 and /75
	function keyOf(key, s) { return typeof key === 'function' ? key(s) : key; }

	/* ------------------------------------------------------------------ *
	 *  Column definitions                                                 *
	 *  kind sets the number format and colour scale (see KINDS).         *
	 *  Labels may be functions of the unit suffix ('/g', '/36', '/75').  *
	 * ------------------------------------------------------------------ */

	var KINDS = {
		rpc:   { digits: 2, scale: 'diverging' },
		pc:    { digits: 1, scale: 'up' },
		pct:   { digits: 1, scale: 'up', after: '%' },
		rortg: { digits: 1, scale: 'diverging', sign: true },
		count: { digits: 1, scale: 'up' },
		fga:   { digits: 0, scale: 'up' },             // season totals, whole shots
		tov:   { digits: 1, scale: 'down' },       // more turnovers shade orange
		rplays: { digits: 1, scale: 'diverging', sign: true },
		rpct:  { digits: 1, scale: 'diverging', sign: true, after: '%' },  // cTS, cPassEff: percentage points
		rtov:  { digits: 1, scale: 'diverging-down', sign: true, after: '%' },  // fewer turnovers (below 0) shade green
		similar: { digits: 0, scale: 'up', after: '%' },                        // similarity score: white at 0%, full green at 100%
		cf:    { digits: 0, scale: 'diverging', centre: 100 },                  // Ceiling factor: white at 100
		gap:   { digits: 2, scale: 'diverging' }                                // a shooting column's gap from average (colour only)
	};

	var TIP = {
		rpc:   'Relative Points Created: points added vs. baseline efficiency',
		cusg:  'Creation Usage %: Percent of on-court plays where the player scores, playmakes, or commits a turnover',
		rortg: 'Context-relative Offensive Rating: Points above baseline per 100 plays used',
		score: 'rPC from scoring',
		pass:  'rPC from playmaking',
		onball:     'ISO, PNR ball handler, and post-up (passing + scoring)',
		space:      'Spot-ups, off-screens, handoffs and pops',
		crash:      'Cuts, putbacks and rolls',
		connect:    'Connective passing: half-court passes other than out of ISO, PNR or Post-up',
		transition: '',                      // no hover text
		scoring:    'Shots, free throws and turnovers other than bad passes',
		playmaking: 'Passes that lead to a shot or shooting foul, and bad passes',
		onballPass: 'Passes out of ISO, PNR and post-ups',
		drivers:    'What drives rPC',
		rplays:     'Plays above expected for position',
		rts:        'Context-relative True Shooting: true shooting % above what is expected for the context and volume',
		rpass:      "Context-relative Pass Efficiency: expected true shooting off the player's passes, above what is expected for the context and volume",
		rtov:       'Context-relative Turnover Rate: total turnover rate above what is expected for the context and volume (lower is better)',
		plays:      'Plays with a scoring attempt, playmaking attempt, or turnover',
		cf:         'Ceiling Factor: how much of the player\'s value per 75 possessions holds up next to a title-caliber team\'s ' +
		            'players, compared with players as valuable against the league-wide baseline. 100 is typical; every ' +
		            '10 points is one standard deviation (250+ possessions)'
	};

	// key: the CSV column (see keyOf). value(row, unit suffix) reads it.
	function col(kind, label, title, key, extra) {
		return $.extend({ kind: kind, label: label, title: title, key: key,
			value: function (r, s) { return key === null ? null : num(r, keyOf(key, s)); } }, extra);
	}
	function per(base) { return function (s) { return base + s; }; }

	var C = {
		rpc: function (ctx, label, title) {
			return col('rpc', label || per('rPC'), title == null ? TIP.rpc : title, per(ctx + ' rPC'));
		},
		cusg: function (ctx, extra) {
			return col('pct', 'cUSG%', TIP.cusg, ctx + ' creation usage', $.extend({ expect: ctx }, extra));
		},
		rortg: function (ctx) {
			return col('rortg', 'cORTG', TIP.rortg, ctx + ' rORTG');
		},
		score: function (part) { return col('rpc', per('Score rPC'), TIP.score, per(part + ' rPC')); },
		pass:  function (part) { return col('rpc', per('Pass rPC'), TIP.pass, per(part + ' rPC')); },
		playmakingPct: function (title, key) { return col('pct', 'Play&shy;making %', title, key, { vs: 'pct' }); }
	};

	var DRIVER = {
		rplays: function (ctx) { return col('rplays', per('cPlays'), TIP.rplays, per(ctx + ' rPlays')); },
		rts:    function (ctx) { return col('rpct', 'cTS', TIP.rts, ctx + ' rTS'); },
		rpass:  function (ctx) { return col('rpct', 'cPassEff', TIP.rpass, ctx + ' rPE'); },
		rtov:   function (ctx) { return col('rtov', 'cTOV%', TIP.rtov, ctx + ' rTOV'); }
	};

	// The groups of a view: its value (rPC, cUSG%, cORTG); its drivers (ts / pass: the context whose cTS /
	// cPassEff it shows, or none where the context has no shots or no passes); for On-ball and Transition,
	// rPC from scoring and from playmaking; and for Overall, Scoring and Playmaking, rPC by context
	// button: a shorter name for the group's button on a phone (groupSwitch), so a view's buttons fit the screen
	// more: columns after cORTG (Overall: the Ceiling factor)
	function valueGroup(label, ctx, title, button, more) {
		return { label: label, button: button, title: title, cols: [C.rpc(ctx), C.cusg(ctx), C.rortg(ctx)].concat(more || []) };
	}
	function driverGroup(ctx, ts, pass) {
		return { label: 'Drivers', title: TIP.drivers, cols: [
			DRIVER.rplays(ctx), ts && DRIVER.rts(ts), pass && DRIVER.rpass(pass), DRIVER.rtov(ctx)
		].filter(Boolean) };
	}
	function scorePassGroup(ctx, title, what, ratioKey) {
		return { label: 'Scoring and playmaking', button: 'Score/Pass', title: title, cols: [
			C.score(ctx + ' Scoring'),
			C.pass(ctx + ' Playmaking'),
			C.playmakingPct('% of ' + what + ' plays used for playmaking', ratioKey)
		] };
	}

	// Volume: creation usage and plays, overall, in each context, then scoring and playmaking
	var CONTEXTS = [['Total', 'Total', null], ['On-ball', 'On-ball', TIP.onball],
	                ['Off-ball: Space', 'Space', TIP.space], ['Off-ball: Crash', 'Crash', TIP.crash],
	                ['Off-ball: Connect', 'Connect', TIP.connect], ['Transition', 'Transi&shy;tion', TIP.transition],
	                ['Scoring', 'Scoring', TIP.scoring], ['Playmaking', 'Play&shy;making', TIP.playmaking]];
	function volumeGroups() {
		return [
			{ label: 'cUSG% by context', title: TIP.cusg, cols: CONTEXTS.map(function (c) {
				return C.cusg(c[0], { label: c[1], title: c[2] === null ? TIP.cusg : c[2] });
			}) },
			{ label: function (s) { return 'Plays' + s + ' by context'; }, title: TIP.plays, cols: CONTEXTS.map(function (c) {
				return col('count', c[1], c[2] === null ? TIP.plays : c[2], per(c[0] + ' Plays'), { expect: c[0] });
			}) }
		];
	}

	// The first column of each view is its headline (rPC; for Volume, Total cUSG%): shown in bold and used
	// for the default sort.
	var VIEWS = {
		overall: [
			valueGroup('Overall', 'Total', undefined, undefined,
			           [col('cf', 'Ceiling<br>factor', TIP.cf, 'Ceiling factor', { ifData: true, width: '46px' })]),
			driverGroup('Total', 'Total', 'Total'),
			{ label: function (s) { return 'rPC' + s + ' by context'; }, button: 'By context', cols: [
				C.rpc('On-ball', 'On-ball', TIP.onball),
				C.rpc('Off-ball: Space', 'Space', TIP.space),
				C.rpc('Off-ball: Crash', 'Crash', TIP.crash),
				C.rpc('Off-ball: Connect', 'Connect', TIP.connect),
				C.rpc('Transition', 'Transi&shy;tion', TIP.transition)
			] }
		],
		onball: [
			valueGroup('On-ball overall', 'On-ball', TIP.onball, 'On-ball'),
			scorePassGroup('On-ball', TIP.onball, 'on-ball', 'On-ball playmaking ratio'),
			driverGroup('On-ball', 'On-ball', 'On-ball')
		],
		space: [
			valueGroup('Space', 'Off-ball: Space', TIP.space),
			driverGroup('Off-ball: Space', 'Off-ball: Space', null)
		],
		crash: [
			valueGroup('Crash', 'Off-ball: Crash', TIP.crash),
			driverGroup('Off-ball: Crash', 'Off-ball: Crash', null)
		],
		connect: [
			valueGroup('Connect', 'Off-ball: Connect', TIP.connect),
			driverGroup('Off-ball: Connect', null, 'Off-ball: Connect')
		],
		transition: [
			valueGroup('Transition overall', 'Transition', TIP.transition, 'Transition'),
			scorePassGroup('Transition', TIP.transition, 'transition', 'Transition playmaking ratio'),
			driverGroup('Transition', 'Transition', 'Transition')
		],
		scoring: [
			valueGroup('Scoring overall', 'Scoring', TIP.scoring, 'Scoring'),
			driverGroup('Scoring', 'Total', null),
			{ label: function (s) { return 'Scoring rPC' + s + ' by context'; }, button: 'By context', cols: [
				C.rpc('On-ball Scoring', 'On-ball', TIP.onball),
				C.rpc('Off-ball: Space', 'Space', TIP.space),
				C.rpc('Off-ball: Crash', 'Crash', TIP.crash),
				C.rpc('Transition Scoring', 'Transi&shy;tion', TIP.transition)
			] }
		],
		playmaking: [
			valueGroup('Playmaking overall', 'Playmaking', TIP.playmaking, 'Playmaking'),
			driverGroup('Playmaking', null, 'Total'),
			{ label: function (s) { return 'Playmaking rPC' + s + ' by context'; }, button: 'By context', cols: [
				C.rpc('On-ball Playmaking', 'On-ball', TIP.onballPass),
				C.rpc('Off-ball: Connect', 'Connect', TIP.connect),
				C.rpc('Transition Playmaking', 'Transi&shy;tion', TIP.transition)
			] }
		],
		volume: volumeGroups()
	};

	// Shooting columns at the end of a view, on the pages that ask for them (create with shooting: true): the
	// context's shots, as the Player Snapshot shows them (shotCells), with FGA and FTA in the page's unit. Scoring shows all his shots. FT% is always
	// his box score FT%, over all his free throws.
	// Distances and catch-and-shoot % by context start in 2013-14 (camera tracking); catch-and-shoot % for
	// all shots too. The block is one group on a phone (one button), its parts' headers shown there too.
	var SHOOTING = { onball: 'On-ball', space: 'Off-ball: Space', crash: 'Off-ball: Crash', transition: 'Transition',
	                 scoring: 'Total' };
	var SHOOTING_FROM = '2013-14';
	function shootingBlock(name) {
		var all = name === 'Total', est = all ? null : 'Estimated';
		function fga(title, key) { return col('fga', 'FGA', title, key, { total: true, vs: 'fga', ctx: PLAYS_CONTEXT[name] }); }
		function fg(title, key) { return col('pct', 'FG%', title, key, { vs: 'pct' }); }
		var parts = [
			// Overall: TS% (the context's free throws over his FT%, as its FTA)
			{ label: 'Field goals', cols: [fga(null, name + ' FGA'), col('pct', 'TS%', est, name + ' TS%', { vs: 'pct' })] },
			{ label: 'Free throws', cols: [
				col('fga', 'FTA', est, name + ' FTA', { total: true, vs: 'fga', ctx: PLAYS_CONTEXT[name] }),
				col('pct', 'FT%', all ? null : 'Overall FT%', 'Total FT%', { vs: 'pct' })
			] }
		];
		DISTANCES.forEach(function (d) {
			parts.push({ label: d[1], title: est, cols: [
				fga(est, name + ' ' + d[0] + ' FGA'),
				fg(est, name + ' ' + d[0] + (d[0] === '3PT' ? ' FG%' : ' eFG%'))
			] });
		});
		parts.push({ label: 'Catch & shoot %', title: 'Share of shots that were catch-and-shoot', cols: [
			col('pct', '16 ft-3P', null, name + ' 16 ft-3PT catch-and-shoot %', { vs: 'pct' }),
			col('pct', '3P', null, name + ' 3PT catch-and-shoot %', { vs: 'pct' })
		] });
		return { label: 'Shooting', parts: parts, cols: [].concat.apply([], parts.map(function (p) { return p.cols; })) };
	}
	// The view's column groups, with its shooting columns if the page asks for them. Rows with no value in a
	// column marked ifData leave it out (the Ceiling factor in the playoffs)
	function viewGroups(view, shooting, spans, rows) {
		var groups = shooting && SHOOTING[view] ? VIEWS[view].concat(shootingBlock(SHOOTING[view])) : VIEWS[view];
		function keep(c) {
			return !(c.ifData && rows && !rows.some(function (r) { var v = r[c.key]; return v != null && v !== ''; }));
		}
		return groups.map(function (g) {
			return g.parts ? g : $.extend({}, g, { cols: g.cols.filter(keep) });
		});
	}

	/* ------------------------------------------------------------------ *
	 *  Formatting and colour                                              *
	 * ------------------------------------------------------------------ */

	function format(v, kind) {
		if (v === null) return '';
		var k = KINDS[kind], txt = v.toFixed(k.digits);
		if (k.sign && parseFloat(txt) > 0) txt = '+' + txt;
		return txt + (k.after || '');
	}

	function mix(a, b, t) {
		t = Math.max(0, Math.min(1, t));
		return [0, 1, 2].map(function (i) { return Math.round(a[i] + t * (b[i] - a[i])); });
	}

	function shade(v, kind, range) {
		var c0 = KINDS[kind].centre || 0;     // the diverging scales' white point
		var lo = range.min - c0, hi = range.max - c0, scale = KINDS[kind].scale, W = WHITE;
		v -= c0;
		if (scale === 'up')   return mix(W, GREEN,  (v - lo) / (hi - lo));
		if (scale === 'down') return mix(W, ORANGE, (v - lo) / (hi - lo));
		// diverging-down: green below zero, white at zero, orange above
		if (scale === 'diverging-down') {
			if (lo >= 0) return mix(W, ORANGE, (v - lo) / (hi - lo));
			if (hi <= 0) return mix(GREEN, W, (v - lo) / (hi - lo));
			return v > 0 ? mix(W, ORANGE, v / hi) : mix(W, GREEN, v / lo);
		}
		// diverging: orange below zero, white at zero, green above
		if (lo >= 0) return mix(W, GREEN, (v - lo) / (hi - lo));
		if (hi <= 0) return mix(ORANGE, W, (v - lo) / (hi - lo));
		return v > 0 ? mix(W, GREEN, v / hi) : mix(W, ORANGE, v / lo);
	}

	function paint(td, v, kind, range) {
		if (v === null || !range) return;
		var c = shade(v, kind, range);
		td.style.backgroundColor = 'rgb(' + c.join(',') + ')';
		td.style.color = (0.299 * c[0] + 0.587 * c[1] + 0.114 * c[2]) / 255 > 0.5 ? '#16191d' : '#ffffff';
	}

	// Shooting columns and playmaking % (c.vs) are coloured green above average and orange below (scripts/site/league_shooting.py):
	// FG% (and every other percentage) by his minus the league's in that column that season; FGA and FTA by his
	// attempts per 75 possessions minus
	// the attempts we expect, his expected plays in the column's context (c.ctx: plays minus rPlays) x the
	// league's attempts there per play. The same colour in every unit. All-time peaks' rows carry their gaps,
	// worked out over the span ("{column} vs expected", "{column} vs league").
	// The context whose plays a column's attempts are measured against (Total: all his shots, so Scoring)
	var PLAYS_CONTEXT = {
		'Total': 'Scoring', 'On-ball': 'On-ball', 'Off-ball: Space': 'Off-ball: Space',
		'Off-ball: Crash': 'Off-ball: Crash', 'Transition': 'Transition'
	};
	var VS = { fga: ' vs expected', pct: ' vs league' };
	function baseKey(c) { return c.total ? c.key.replace(/\/(g|36|75)$/, '') : c.key; }
	function gapOf(c, row) {
		var k = baseKey(c), name = k + VS[c.vs];
		if (name in row) return num(row, name);
		var avg = LEAGUE && LEAGUE[String(row.Year || '').trim()], a = avg && avg[k];
		var v = num(row, k);
		if (a == null || v === null) return null;
		if (c.vs === 'pct') return v - a;
		var poss = num(row, 'Possessions'), plays = num(row, c.ctx + ' Plays/75'), rp = num(row, c.ctx + ' rPlays/75');
		return poss && plays !== null && rp !== null ? v / poss * 75 - (plays - rp) * a : null;
	}
	// Creation usage and plays (c.expect: the context) are coloured against the volume we'd expect from a player
	// in his role: white there, green above, orange below. So they use the gap itself, cPlays per 75
	// possessions, on its own colour scale, in every unit. All-time peaks' rows carry cPlays per game only:
	// their possessions a game come from all his plays and his creation usage.
	function extraPlays(c, row) {
		var v = num(row, c.expect + ' rPlays/75');
		if (v !== null) return v;
		var g = num(row, c.expect + ' rPlays/g'), plays = num(row, 'Total Plays/g'), usage = num(row, 'Total creation usage');
		return g !== null && plays && usage ? g * 75 / (100 * plays / usage) : null;
	}
	// Paint a cell: a shooting column by its gap from average, usage and plays by their gap from the volume we
	// expect, any other by its value. range: the column's colour scale if already looked up
	function paintCell(td, v, c, s, row, range) {
		if (v === null) return;
		if (c.expect) {
			var e = RANGES && RANGES[c.expect + ' rPlays/75'];
			return paint(td, extraPlays(c, row), 'rplays', e ? { min: e[0], max: e[1] } : null);
		}
		if (!c.vs) return paint(td, v, c.kind, range !== undefined ? range : rangeFor(c, s));
		var r = RANGES && RANGES[baseKey(c) + VS[c.vs]];
		paint(td, gapOf(c, row), 'gap', r ? { min: r[0], max: r[1] } : null);
	}

	// Colour scale of a column in the current unit, or null (no scale: the cell stays white)
	function rangeFor(c, s) {
		var r = RANGES && c.key !== null ? RANGES[keyOf(c.key, s)] : null;
		return r ? { min: r[0], max: r[1] } : null;
	}

	/* ------------------------------------------------------------------ *
	 *  Building the table                                                 *
	 * ------------------------------------------------------------------ */

	function text(label, s) { return typeof label === 'function' ? label(s) : label; }

	// noSort: group headers spanning several columns don't sort
	function th(label, title, rows, span, cls, noSort) {
		return '<th' + (rows > 1 ? ' rowspan="' + rows + '"' : '') + (span > 1 ? ' colspan="' + span + '"' : '') +
			(title ? ' title="' + title + '"' : '') + (cls ? ' class="' + cls + '"' : '') +
			(noSort ? ' data-dt-order="disable"' : '') + '>' + label + '</th>';
	}

	function classes() {
		return Array.prototype.filter.call(arguments, Boolean).join(' ');
	}

	function statColumn(c, s, cls) {
		if (c.placeholder) {
			return {
				data: function () { return null; },
				orderable: false,
				searchable: false,
				className: classes(cls, 'placeholder-stat'),
				render: function () { return '&ndash;'; }
			};
		}
		var range = rangeFor(c, s);
		return {
			data: function (row) { return c.value(row, s); },
			type: 'num',
			width: c.width,            // the Ceiling factor: narrower than the rest
			className: cls,
			orderSequence: ['desc', 'asc'],
			render: function (v, type) {
				if (type === 'display') return format(v, c.kind);
				if (type === 'sort' || type === 'type') return v === null ? -Infinity : v;
				return v === null ? '' : v;
			},
			createdCell: function (td, v, row) { paintCell(td, v, c, s, row, range); }
		};
	}

	// The bar at the top of the page stays in place (assets/css/site.css), so a table's column
	// headings stay in place just under it
	function barHeight() {
		var bar = document.querySelector('.site-bar');
		return bar ? bar.getBoundingClientRect().height : 0;
	}

	// Column headings stay in view while the page scrolls past a table: its header row moves down
	// to sit just under the stats bar. (Done here rather than with CSS position: sticky, which can't
	// work inside a box that scrolls sideways, as tables do on a phone.)
	var heads = [], headsWaiting = false;
	function moveHeads() {
		headsWaiting = false;
		var top = barHeight();
		heads = heads.filter(function (t) { return document.body.contains(t); });
		heads.forEach(function (t) {
			var head = t.tHead;
			if (!head) return;
			var box = t.getBoundingClientRect(), h = head.offsetHeight;
			var dy = Math.max(0, Math.min(top - box.top, box.height - h - (t.tBodies[0] && t.tBodies[0].rows[0] ? t.tBodies[0].rows[0].offsetHeight : 0)));
			head.style.transform = dy > 0 ? 'translateY(' + dy + 'px)' : '';
			head.classList.toggle('is-stuck', dy > 0);
		});
	}
	function queueHeads() {
		if (!headsWaiting) { headsWaiting = true; window.requestAnimationFrame(moveHeads); }
	}
	function stickHead(t) {
		if (heads.indexOf(t) < 0) heads.push(t);
		if (heads.length === 1 && !stickHead.on) {
			stickHead.on = true;
			window.addEventListener('scroll', queueHeads, { passive: true });
			window.addEventListener('resize', queueHeads);
		}
		moveHeads();
	}

	// A fade at the right edge of a table's box while it has more columns to scroll to
	// (stat-tables.css, .table-wrap)
	function edges(box) {
		box = $(box);
		if (!box.length) return;
		if (!box.parent().hasClass('table-wrap')) {
			box.wrap('<div class="table-wrap"></div>');
			box.on('scroll', function () { edge(box); });
			$(window).on('resize', function () { edge(box); });
		}
		edge(box);
	}
	function edge(box) {
		var b = box[0];
		if (!b) return;
		box.parent().toggleClass('more-right', b.scrollLeft + b.clientWidth < b.scrollWidth - 2);
	}

	// A season as 2013-14, or 13-14 on a phone (stat-tables.css, .yr-c)
	function seasonText(season) {
		season = String(season).trim();
		return /^\d{4}-\d{2}$/.test(season) ? '<span class="yr-c">' + season.slice(0, 2) + '</span>' + season.slice(2) : season;
	}

	// Menu names. A choice with a closed name (data-closed) shows it while the menu is closed, on every
	// screen, and its full name (its text) in the open list. On a phone, a choice with a short name
	// (data-short) shows it while closed (and, without a closed name, in the list too), so the menus fit
	// side by side
	function shortNames() {
		var phone = window.matchMedia('(max-width: 480px)');
		function closed(o) {
			if (o.dataset.short && phone.matches) return o.dataset.short;
			return o.dataset.closed || o.dataset.long;
		}
		function fill() {
			document.querySelectorAll('option[data-short], option[data-closed]').forEach(function (o) {
				if (!o.dataset.long) o.dataset.long = o.textContent;
				o.textContent = closed(o);
			});
		}
		fill();
		phone.addEventListener('change', fill);

		// Opening: the full names, with the menu held at its width so the row doesn't move and its own text
		// hidden (.menu-open, stat-tables.css) rather than cut off; picking a choice or leaving the menu
		// puts the closed names back
		var open = null, openedAt = 0;
		function shut() {
			if (!open) return;
			open.querySelectorAll('option[data-closed]').forEach(function (o) { o.textContent = closed(o); });
			open.style.width = '';
			open.classList.remove('menu-open');
			open = null;
		}
		document.addEventListener('pointerdown', function (e) {
			var sel = e.target.closest && e.target.closest('select');
			if (sel === open) return;
			shut();
			if (!sel || sel.disabled || !sel.querySelector('option[data-closed]')) return;
			sel.style.width = sel.getBoundingClientRect().width + 'px';
			sel.classList.add('menu-open');
			sel.querySelectorAll('option[data-closed]').forEach(function (o) { o.textContent = o.dataset.long; });
			open = sel;
			openedAt = Date.now();
		}, true);
		document.addEventListener('change', shut, true);
		document.addEventListener('blur', function (e) { if (e.target === open) shut(); }, true);
		// The page has the mouse back once the list is closed (Escape, or the same choice picked again)
		document.addEventListener('pointermove', function () { if (open && Date.now() - openedAt > 400) shut(); });
	}

	// opts.el     table selector
	// opts.lead   leading columns: { label, data(row), render(value, type, row), width, className,
	//             orderable, type, stick }; stick: on a phone the column stays in place while the rest
	//             scrolls sideways (up to two columns)
	// opts.rows   function returning the CSV rows to show
	// opts.rank   true: column 0 is a rank by the current sort, ignoring the search box
	// opts.sort   function(index of the headline rPC) → DataTables order; default: highest first. With
//             its own order (Player Career: by season), the sorted column isn't shaded darker until
//             someone sorts by a heading; [] keeps the rows in opts.rows()'s order
	// opts.pageLength   rows per page; default: one page with every row
	function create(opts) {
		var $t = $(opts.el), dt = null, searchText = '', watcher = null, shown = 0, shownView = null;

		$t.on('click', 'thead th', function () { $t.removeClass('quiet-sort'); });

		function draw(view, unit) {
			var s = SUFFIX[unit], top = [], bottom = [], columns = [], sticky = 0;

			opts.lead.forEach(function (c, i) {
				var stick = c.stick && 'stick-col' + (sticky++ ? ' stick-2' : '');
				top.push(th(c.label, c.title, 2, 1, classes(stick, 'grp-lead')));
				columns.push({
					data: c.data,
					render: c.render,
					type: c.type,
					width: c.width,
					orderable: c.orderable !== false,
					className: classes(c.className, stick, i === opts.lead.length - 1 && 'group-separator')
				});
			});

			var primary = columns.length, groups = viewGroups(view, opts.shooting, opts.spans, opts.rows && opts.rows());
			// A group with parts (the shooting columns) is one group on a phone, with a header over each part
			// that shows there too; any other group's header gives way to its button on a phone
			groups.forEach(function (g, gi) {
				var grp = 'grp-' + gi;
				(g.parts || [g]).forEach(function (p) {
					var cols = p.cols.map(function (c) { return rateCell(c, s); });
					top.push(th(text(p.label, s), p.title, 1, cols.length,
					            classes('group-separator', !g.parts && 'grp-head', grp), true));
					cols.forEach(function (c, j) {
						var cls = classes(columns.length === primary && 'primary-stat',
						                  j === cols.length - 1 && 'group-separator', grp);
						bottom.push(th(text(c.label, s), c.title, 1, 1, classes(c.placeholder && 'placeholder-stat', grp)));
						columns.push(statColumn(c, s, cls));
					});
				});
			});
			groupSwitch(view, s, groups);

			if (dt) { dt.destroy(); dt = null; }
			// The Volume view (16 stat columns) and the views with shooting columns need 60px a column or
			// their numbers and headings run into each other: on a narrower screen the table scrolls
			// sideways (stat-tables.css)
			var wide = view === 'volume' || groups !== VIEWS[view];
			$t.attr('data-view', view).toggleClass('wide-table', wide);
			$t[0].style.setProperty('--min-width', wide ? Math.ceil(leadWidth() + 60 * (columns.length - primary)) + 'px' : '0px');
			$t.html('<thead><tr>' + top.join('') + '</tr><tr>' + bottom.join('') + '</tr></thead><tbody></tbody>');

			// DataTables drops the table's events when it is destroyed, so re-attach the note
			// about estimated seasons before each build
			if (window.BucketsEst) BucketsEst.watch(opts.el);

			var order = opts.sort ? opts.sort(primary) : [[primary, 'desc']];
			dt = $t.DataTable({
				data: opts.rows(),
				columns: columns,
				order: order,
				search: { search: searchText },
				paging: !!opts.pageLength,
				pageLength: opts.pageLength,
				info: !!opts.pageLength,
				autoWidth: false,
				layout: { topStart: null, topEnd: null,
				          bottomStart: opts.pageLength ? 'info' : null, bottomEnd: opts.pageLength ? 'paging' : null },
				drawCallback: opts.rank ? numberRanks : null
			});
			$t.toggleClass('quiet-sort', !(order.length === 1 && order[0][0] === primary && order[0][1] === 'desc'));
			if (sticky > 1) placeSecond();
			stickHead($t[0]);
			edges($t.closest('.table-container'));
			shootingNote(view, groups !== VIEWS[view]);
		}

		// Under a table with shooting columns and seasons before 2013-14: what those seasons don't have
		function shootingNote(view, shooting) {
			var box = $t.closest('.table-container'), outer = box.parent('.table-wrap').length ? box.parent() : box;
			var note = outer.next('.shooting-note');
			// A row's season, or a span's earliest (All-time peaks)
			var first = function (r) { return r.Year ? String(r.Year).trim() : String(r.Seasons || '').split(' ').sort()[0]; };
			var early = shooting && opts.rows().some(function (r) { return first(r) < SHOOTING_FROM; });
			if (!early) { note.remove(); return; }
			if (!note.length) note = $('<p class="shooting-note">').insertAfter(outer);
			// The same words on every page: blank cells before then, or (All-time peaks) a span's later seasons only
			note.text((SHOOTING[view] === 'Total' ? 'Catch-and-shoot %' : 'Distances and catch-and-shoot %') +
				' only from ' + SHOOTING_FROM + '.');
		}

		// The leading columns' set widths (px or em), together
		function leadWidth() {
			var fs = parseFloat(getComputedStyle($t[0]).fontSize) || 16;
			return opts.lead.reduce(function (w, c) {
				var m = /^([\d.]+)(px|em)$/.exec(c.width || '');
				return w + (m ? parseFloat(m[1]) * (m[2] === 'em' ? fs : 1) : 0);
			}, 0);
		}

		// On a phone, one group of columns at a time (Overall, Drivers, by context…), picked with a row
		// of buttons above the table; the columns that lead the table always show (stat-tables.css)
		function groupSwitch(view, s, groups) {
			var box = $t.closest('.table-container');
			if (!box.length) return;
			if (view !== shownView) { shown = 0; shownView = view; }
			shown = Math.min(shown, groups.length - 1);
			// One row of buttons per table, kept across redraws (edges() wraps the box after the first)
			var bar = box.data('switch');
			if (!bar) {
				bar = $('<div class="group-switch" role="group" aria-label="Columns">').insertBefore(box.parent('.table-wrap').length ? box.parent() : box);
				box.data('switch', bar);
			}
			bar.empty();
			groups.forEach(function (g, gi) {
				$('<button type="button">').html(text(g.button || g.label, s).replace(/&shy;/g, ''))
					.attr('aria-pressed', gi === shown)
					.on('click', function () {
						shown = gi;
						bar.children().attr('aria-pressed', false);
						$(this).attr('aria-pressed', true);
						setShown(box, groups.length);
					}).appendTo(bar);
			});
			box.addClass('group-view');
			setShown(box, groups.length);
		}
		function setShown(box, n) {
			for (var i = 0; i < 4; i++) box.toggleClass('show-' + i, i === shown);
			box.scrollLeft(0);
			moveHeads();
			edge(box);
		}

		// The second column that stays in place sits against the first, whose width changes with the names shown
		function placeSecond() {
			if (!window.ResizeObserver) return;
			if (watcher) watcher.disconnect();
			var first = $t.find('th.stick-col')[0];
			watcher = new ResizeObserver(function () {
				var w = Math.floor(first.getBoundingClientRect().width);
				if (w) $t[0].style.setProperty('--stick-2', w + 'px');
			});
			watcher.observe(first);
		}

		// Rank by the current sort over all rows, so a searched-for player keeps his rank
		function numberRanks() {
			var api = this.api(), rank = {};
			api.rows({ order: 'applied', search: 'none' }).indexes().each(function (idx, i) { rank[idx] = i + 1; });
			api.rows({ order: 'applied', search: 'applied', page: 'current' }).every(function () {
				this.node().cells[0].textContent = rank[this.index()];
			});
		}

		return {
			draw: draw,
			search: function (txt) {
				searchText = txt;
				if (dt) dt.search(txt).draw();
			}
		};
	}

	/* ------------------------------------------------------------------ *
	 *  Player Snapshot tables                                             *
	 *  One player-season: each row is a context (On-ball, Space, …) and  *
	 *  each cell is one of the column definitions above, coloured on the *
	 *  same scale as that column on the other pages.                     *
	 * ------------------------------------------------------------------ */

	// The drivers of rPC (docs/calculation_spec.md, "What drives rPC")
	// One row of the snapshot's table: value (rPC, cUSG%, cORTG), the drivers, then shooting. ts / pass: the
	// context whose cTS / cPassEff the row shows, or null for none (Space and Crash have no passing).
	// shots: the context whose shots it shows, or null for none (Connect and Playmaking are all passing;
	// Scoring's are the Overall row's). row: 'lead' (bold) or 'gap' (a gap above it)
	function contextRow(label, ctx, title, ts, pass, shots, row) {
		return { label: label, title: title, lead: row === 'lead', gap: row === 'gap', cells: [
			C.rpc(ctx), C.cusg(ctx), C.rortg(ctx),
			DRIVER.rplays(ctx), ts ? DRIVER.rts(ts) : null, pass ? DRIVER.rpass(pass) : null, DRIVER.rtov(ctx)
		].concat(shotCells(shots)) };
	}

	// Shooting: field goal attempts and TS% over all shots, free throws, then FGA and FG%
	// from each distance. FG% from a two-point distance
	// is its eFG% (the same number for twos). Free-throw attempts for contexts (so TS% too) are
	// estimates (their free throws made over his season FT%); FT% is his box score, on the Overall row
	// only. These come from the shot chart file (BucketsTables.loadSeason with shotChart), the contexts'
	// distance columns from the season file. Distances for contexts are estimates. FGA and FTA are in the
	// page's unit (rateCell). name: null for a row with no shots.
	var DISTANCES = [['0-3 ft', '0-3 ft'], ['3-10 ft', '3-10 ft'], ['10-16 ft', '10-16 ft'],
	                 ['16 ft-3PT', '16 ft-3P'], ['3PT', '3P']];
	function shotCells(name) {
		if (!name) return new Array(4 + 2 * DISTANCES.length).fill(null);
		// The column headers come from the Overall row, so have no hover text; an estimated cell's says so
		// (cellTitle). Every cell is coloured by its gap from average (vs, gapOf)
		var est = name === 'Total' ? {} : { cellTitle: 'Estimated' };
		var fga = { total: true, vs: 'fga', ctx: PLAYS_CONTEXT[name] }, fg = { vs: 'pct' };
		var cells = [
			col('fga', 'FGA', null, name + ' FGA', fga),
			col('pct', 'TS%', null, name + ' TS%', $.extend({}, fg, est)),
			col('fga', 'FTA', null, name + ' FTA', $.extend({}, fga, est)),
			name === 'Total' ? col('pct', 'FT%', null, 'Total FT%', fg) : null
		];
		DISTANCES.forEach(function (d) {
			cells.push(col('fga', 'FGA', null, name + ' ' + d[0] + ' FGA', $.extend({}, fga, est)));
			cells.push(col('pct', 'FG%', null, name + ' ' + d[0] + (d[0] === '3PT' ? ' FG%' : ' eFG%'), $.extend({}, fg, est)));
		});
		return cells;
	}
	// groups: header over each run of columns; the column headers come from the first row's cells. part: which
	// of the switch's parts (snapshotSwitch) has the group: 0 value, 1 drivers, 2 shot distribution
	var SNAPSHOT = {
		groups: [{ label: 'Value', size: 3, part: 0 }, { label: 'Drivers', title: TIP.drivers, size: 4, part: 1 },
		         { label: 'Field goals', size: 2, part: 2 }, { label: 'Free throws', size: 2, part: 2 }]
			.concat(DISTANCES.map(function (d) { return { label: d[1], size: 2, part: 2 }; })),
		rows: [
			contextRow('Overall', 'Total', null, 'Total', 'Total', 'Total', 'lead'),
			contextRow('On-ball', 'On-ball', TIP.onball, 'On-ball', 'On-ball', 'On-ball', 'gap'),
			contextRow('Space', 'Off-ball: Space', TIP.space, 'Off-ball: Space', null, 'Off-ball: Space'),
			contextRow('Crash', 'Off-ball: Crash', TIP.crash, 'Off-ball: Crash', null, 'Off-ball: Crash'),
			contextRow('Connect', 'Off-ball: Connect', TIP.connect, null, 'Off-ball: Connect', null),
			contextRow('Transition', 'Transition', TIP.transition, 'Transition', 'Transition', 'Transition'),
			contextRow('Scoring', 'Scoring', TIP.scoring, 'Total', null, null, 'gap'),
			contextRow('Playmaking', 'Playmaking', TIP.playmaking, null, 'Total', null)
		]
	};

	// A season total (a cell with total: true) per game, per 36 minutes or per 75 possessions, worked out
	// as the pipeline works out its /g, /36 and /75 columns (scripts/calculate/build_season.py, _rates):
	// the total over Games, Minutes / 36 or Possessions / 75. Its colour scale is "{column}{suffix}"
	// (scripts/site/build_site_data.py, fga_rates).
	function perUnit(row, total, s) {
		if (total === null) return null;
		var d = s === '/g' ? num(row, 'Games') : s === '/36' ? num(row, 'Minutes') / 36 : num(row, 'Possessions') / 75;
		return d ? total / d : null;
	}
	function rateCell(c, s) {
		if (!c || !c.total) return c;
		return $.extend({}, c, { kind: 'count', label: text(c.label, s) + s, key: c.key + s,
			value: function (r) { return perUnit(r, c.value(r, s), s); } });
	}

	// Fill table el with the snapshot's table for one CSV row
	function snapshot(el, row, unit) {
		var spec = SNAPSHOT, s = SUFFIX[unit];
		var cellsOf = function (rd) { return rd.cells.map(function (c) { return rateCell(c, s); }); };
		var heads = cellsOf(spec.rows[0]);
		var top = [th('', null, 2, 1, 'row-label group-separator')], bottom = [], groupEnd = {}, i = 0, colGroup = {};
		spec.groups.forEach(function (g) {
			// On a phone value and drivers show on their own, without their header: the button names them
			var grp = 'grp-' + g.part;
			top.push(th(g.label, g.title, 1, g.size, classes('group-separator', g.part < 2 && 'grp-head', grp)));
			for (var j = 0; j < g.size; j++, i++) {
				var c = heads[i];
				colGroup[i] = grp;
				bottom.push(th(text(c.label, s), c.title, 1, 1,
					classes(j === g.size - 1 && 'group-separator', c.placeholder && 'placeholder-stat', grp)));
			}
			groupEnd[i - 1] = true;
		});
		var head = '<tr>' + top.join('') + '</tr><tr>' + bottom.join('') + '</tr>';

		var table = $(el).html('<thead>' + head + '</thead>')[0];
		var body = table.createTBody();

		spec.rows.forEach(function (rd) {
			var tr = body.insertRow(), name = tr.insertCell();
			name.className = 'row-label group-separator';
			tr.className = classes(rd.gap && 'row-gap', rd.lead && 'row-lead');
			if (rd.title) name.title = rd.title;
			name.innerHTML = rd.label;
			cellsOf(rd).forEach(function (c, j) {
				var td = tr.insertCell();
				td.className = classes(groupEnd[j] && 'group-separator', c && c.placeholder && 'placeholder-stat', colGroup[j]);
				if (!c) return;
				if (c.placeholder) { td.innerHTML = '&ndash;'; td.title = c.title; return; }
				var v = c.value(row, s);
				td.textContent = format(v, c.kind);
				if (c.cellTitle) td.title = c.cellTitle;
				paintCell(td, v, c, s, row);
			});
		});
		stickHead(table);
		edges($(table).closest('.table-container'));
		snapshotSwitch(table);
	}

	// Where the snapshot's table is too wide for the screen, one part of its columns at a time, picked with
	// buttons above it: value, drivers or shot distribution on a phone; value and drivers together, or shot
	// distribution, on a screen in between (stat-tables.css). A wide screen shows them all, and no buttons.
	// The note under the table is about the shots, so it shows with them (shots-shown).
	var PARTS = [['Value', 0, 'on-phone'], ['Drivers', 1, 'on-phone'], ['Value and drivers', 0, 'on-mid'],
	             ['Shot distribution', 2, '']];
	function snapshotSwitch(table) {
		var $tb = $(table), box = $tb.closest('.table-container'), bar = $tb.data('switch');
		if (!bar) {
			bar = $('<div class="group-switch" role="group" aria-label="Columns">').insertBefore(box.parent());
			$tb.data('switch', bar);
		}
		bar.empty();
		function set(k) {
			$tb.data('shown', k);
			for (var i = 0; i < 3; i++) $tb.toggleClass('show-' + i, i === k);
			$tb.closest('.snapshot-summary').toggleClass('shots-shown', k === 2);
			bar.children().each(function (i) {
				var p = PARTS[i];
				$(this).attr('aria-pressed', p[1] === k || (p[2] === 'on-mid' && k === 1));
			});
			box.scrollLeft(0);
			moveHeads();
			edge(box);
		}
		PARTS.forEach(function (p) {
			$('<button type="button">').text(p[0]).addClass(p[2]).on('click', function () { set(p[1]); }).appendTo(bar);
		});
		$tb.addClass('group-view');
		set($tb.data('shown') || 0);
	}

	/* ------------------------------------------------------------------ *
	 *  Small page helpers                                                 *
	 * ------------------------------------------------------------------ */

	function urlParam(name) {
		return new URLSearchParams(window.location.search).get(name) || '';
	}

	// Data files are fetched with cache 'no-cache': the browser asks the server each time whether its saved
	// copy is still current (a short "not changed" reply if so), so a new day's data shows at once
	function getFile(url) {
		return fetch(url, { cache: 'no-cache' }).then(function (r) {
			if (!r.ok) throw new Error(r.status + ' ' + url);
			return r;
		});
	}
	function parseCSV(url, done, fail) {
		getFile(url).then(function (r) { return r.text(); }).then(function (text) {
			return Papa.parse(text, { header: true, skipEmptyLines: true }).data;
		}).then(done, function (err) { console.error('Error loading ' + url + ':', err); fail(err); });
	}

	// Loads each file once. A file that fails to load is forgotten, so picking it again tries again.
	var cache = {};
	function once(file, load) {
		if (!cache[file]) {
			cache[file] = load();
			cache[file].catch(function () { delete cache[file]; });
		}
		return cache[file];
	}
	function fetchCSV(file) {
		return once(file, function () {
			return new Promise(function (ok, fail) { parseCSV(DATA + file, ok, fail); });
		});
	}
	function fetchJSON(file) {
		return once(file, function () { return getFile(DATA + file).then(function (r) { return r.json(); }); });
	}
	// shots: also the league's shooting averages (LEAGUE), for the shooting columns' colours
	function withRanges(p, type, shots) {
		var t = TYPES[typeOf(type)];
		return Promise.all([p, fetchJSON('site/colour-ranges' + t.sfx + '.json'),
		                    shots ? fetchJSON('site/league-shooting' + t.base + '.json') : null]).then(function (res) {
			RANGES = res[1].ranges;
			if (res[2]) LEAGUE = res[2].seasons;
			return res[0];
		});
	}
	function ready(rows) {
		if (window.BucketsEst) BucketsEst.load(rows);
		return rows;
	}

	// Every season. opts.shotChart: also the shooting columns' file (site/league-table-shots.csv, same row
	// order), its columns added to the matching rows
	function loadCSV(done, type, opts) {
		var t = TYPES[typeOf(type)], parts = [fetchCSV('league-table-site' + t.sfx + '.csv')];
		if (opts && opts.shotChart) parts.push(fetchCSV('site/league-table-shots' + t.base + '.csv'));
		withRanges(Promise.all(parts), type, opts && opts.shotChart).then(addShots).then(ready).then(done);
	}

	// One player's seasons with the type's snapshot minimum of possessions (site/players/; only players in
	// the type's index have a file). The file name is build_site_data.py's player_file: "LeBron James" ->
	// lebron-james. Two names with the same file name share it, so pick the player's rows by name.
	function playerFile(name) {
		return String(name).toLowerCase().replace(/[^a-z0-9]+/g, '-').replace(/^-+|-+$/g, '') || 'player';
	}
	function loadPlayer(player, done, type, fail) {
		withRanges(fetchCSV('site/players/' + playerFile(player) + TYPES[typeOf(type)].sfx + '.csv'), type, true)
			.then(ready).then(done, fail);
	}

	// Every player's best spans, both season types (the title baseline's: all-time-peaks-title.csv)
	function loadPeaks(done, type) {
		withRanges(fetchCSV('all-time-peaks' + (typeOf(type) === 'title' ? '-title' : '') + '.csv'), type).then(done);
	}

	// {seasons: [...], players: {player: [his seasons with 600+ possessions (playoffs: 150+)]}}
	function loadIndex(done, type) {
		withRanges(fetchJSON('site/index' + TYPES[typeOf(type)].base + '.json'), type).then(done);
	}

	// One season's rows. opts.shotChart: also its shot chart file, with its columns added to the
	// matching rows (same row order in both files). opts.type: the season type.
	function loadSeason(season, done, opts) {
		var type = opts && opts.type;
		var t = TYPES[typeOf(type)], file = 'site/' + encodeURIComponent(season);
		var parts = [fetchCSV(file + t.sfx + '.csv')];
		if (opts && opts.shotChart) parts.push(fetchCSV(file + t.base + '-shots.csv'));
		withRanges(Promise.all(parts), type, opts && opts.shotChart).then(addShots).then(ready).then(done);
	}

	// [rows, shot rows (or none)] -> rows, with the shot rows' columns added to the rows they match (same order)
	function addShots(res) {
		var rows = res[0];
		if (res[1] && !rows.shotsAdded) {
			res[1].forEach(function (sr, i) { if (rows[i] && rows[i].Player === sr.Player) $.extend(rows[i], sr); });
			rows.shotsAdded = true;
		}
		return rows;
	}

	/* ------------------------------------------------------------------ *
	 *  Player Snapshot overview                                           *
	 * ------------------------------------------------------------------ */

	// One row per stat. Each row has two bars: volume (his creation usage in that row, from 0) and
	// value (rPC in the page's unit). Overall's volume bar runs up to the highest Total creation usage;
	// the other rows share one scale, up to the highest creation usage among them (volume_top); both over
	// regular seasons with 1,000+ possessions. A season past the end fills the bar.
	// Every value bar starts from a line a third of the way along (ZERO), at zero rPC. Above it the bar
	// runs right, in a straight line up to the highest regular season with 1,000+ possessions at the right
	// end; below it, left down to the lowest at the left end. The playoffs use the same scale
	// (overview-scale.json, from scripts/site/build_site_data.py). A season with fewer possessions, or a
	// playoff run, can go past an end: its bar stops there. The colour follows the bar's length: grey at the
	// line, full green at the right end, full orange at the left, mixed so the eye reads halfway as halfway
	// (OKLab). The volume bar's colour is the tables' for usage (extraPlays): grey at the volume we'd expect
	// from a player in his role, toward green above it and orange below. gap: a line above the row.
	var OVERVIEW = [
		{ label: 'Overall', key: 'Total rPC', lead: true },
		{ label: 'On ball', key: 'On-ball rPC', gap: true },
		{ label: 'Space', key: 'Off-ball: Space rPC' },
		{ label: 'Crash', key: 'Off-ball: Crash rPC' },
		{ label: 'Connect', key: 'Off-ball: Connect rPC' },
		{ label: 'Transition', key: 'Transition rPC' },
		{ label: 'Scoring', key: 'Scoring rPC', gap: true },
		{ label: 'Passing', key: 'Playmaking rPC' }       // the short word: 'Playmaking' runs into the bar on a phone
	];
	var MID = [176, 181, 185];                       // bar colour at the line
	var ZERO = 1 / 3;                                // where the line sits along the bar
	var ZERO_LINE = '<div class="ov-zero" style="left:' + (100 * ZERO).toFixed(2) + '%"></div>';

	// Mix colours a and b (RGB 0-255), t of the way from a to b, in OKLab: steps that look even to the eye
	function toLinear(c) { c /= 255; return c <= 0.04045 ? c / 12.92 : Math.pow((c + 0.055) / 1.055, 2.4); }
	function fromLinear(c) {
		c = c <= 0.0031308 ? 12.92 * c : 1.055 * Math.pow(c, 1 / 2.4) - 0.055;
		return Math.round(255 * Math.max(0, Math.min(1, c)));
	}
	function toLab(rgb) {
		var r = toLinear(rgb[0]), g = toLinear(rgb[1]), b = toLinear(rgb[2]);
		var l = Math.cbrt(0.4122214708 * r + 0.5363325363 * g + 0.0514459929 * b);
		var m = Math.cbrt(0.2119034982 * r + 0.6806995451 * g + 0.1073969566 * b);
		var s = Math.cbrt(0.0883024619 * r + 0.2817188376 * g + 0.6299787005 * b);
		return [0.2104542553 * l + 0.7936177850 * m - 0.0040720468 * s,
		        1.9779984951 * l - 2.4285922050 * m + 0.4505937099 * s,
		        0.0259040371 * l + 0.7827717662 * m - 0.8086757660 * s];
	}
	function fromLab(lab) {
		var l = Math.pow(lab[0] + 0.3963377774 * lab[1] + 0.2158037573 * lab[2], 3);
		var m = Math.pow(lab[0] - 0.1055613458 * lab[1] - 0.0638541728 * lab[2], 3);
		var s = Math.pow(lab[0] - 0.0894841775 * lab[1] - 1.2914855480 * lab[2], 3);
		return [fromLinear(4.0767416621 * l - 3.3077115913 * m + 0.2309699292 * s),
		        fromLinear(-1.2684380046 * l + 2.6097574011 * m - 0.3413193965 * s),
		        fromLinear(-0.0041960863 * l - 0.7034186147 * m + 1.7076147010 * s)];
	}
	function mixEven(a, b, t) {
		var x = toLab(a), y = toLab(b);
		t = Math.max(0, Math.min(1, t));
		return fromLab([0, 1, 2].map(function (i) { return x[i] + t * (y[i] - x[i]); }));
	}

	// The volume bar's colour for context ctx; the style sheet's grey if the row has no expected volume
	function volumeColour(ctx, row) {
		var e = RANGES && RANGES[ctx + ' rPlays/75'], x = extraPlays({ expect: ctx }, row);
		if (!e || x === null) return '';
		return ';background:rgb(' + (x >= 0 ? mixEven(MID, GREEN, x / e[1]) : mixEven(MID, ORANGE, x / e[0])).join(',') + ')';
	}

	// Where v falls along the bar, 0-1, on a column's scale [lowest, highest, centre]
	function along(v, sc) {
		var t = v >= sc[2] ? ZERO + (1 - ZERO) * (v - sc[2]) / (sc[1] - sc[2])
		                   : ZERO - ZERO * (sc[2] - v) / (sc[2] - sc[0]);
		return Math.max(0, Math.min(1, t));
	}

	// A value bar from the line: at is where its end falls along the bar, 0-1. Its colour goes by its length
	function valueBar(at) {
		var a = Math.min(at, ZERO), b = Math.max(at, ZERO);
		var c = at >= ZERO ? mixEven(MID, GREEN, (at - ZERO) / (1 - ZERO)) : mixEven(MID, ORANGE, (ZERO - at) / ZERO);
		return '<div class="ov-track"><div class="ov-fill" style="left:' + (100 * a).toFixed(1) + '%;width:' +
			(100 * (b - a)).toFixed(1) + '%;background:rgb(' + c.join(',') + ')"></div>' + ZERO_LINE + '</div>';
	}

	// The card's last row, the Ceiling factor: its bar starts at 100 and its ends are the tables' colour scale's
	// (colour-ranges.json). No row where the season has none (the playoffs, or under 250 possessions)
	function ceilingRow(row) {
		var v = num(row, 'Ceiling factor'), e = RANGES && RANGES['Ceiling factor'];
		if (v === null || !e) return '';
		return '<div class="ov-row ov-gap ov-ceiling"><div class="ov-label" title="' + TIP.cf + '">Ceiling factor</div>' +
			valueBar(along(v, [e[0], e[1], KINDS.cf.centre])) +
			'<div class="ov-value">' + format(v, 'cf') + '<span class="ov-stat"></span></div></div>';
	}

	// The hoop from the site's top bar (partials/header.html), dark where that one is white
	var LOGO = '<svg class="ov-logo" viewBox="7 8 50 50" width="30" height="30" aria-hidden="true" fill="none" stroke-linecap="round" stroke-linejoin="round">' +
		'<path stroke="#e5484d" stroke-width="2.9" d="M32 11.5A22 6.5 0 0 1 32 24.5M32 24L39.5 39.5L42 55M52 24L39.5 39.5L32 55M52 24L42 55"/>' +
		'<path stroke="#16191d" stroke-width="4.1" d="M12 24L22 55M12 24L24.5 39.5L32 55M32 24L24.5 39.5L22 55"/>' +
		'<path stroke="#16191d" stroke-width="5.4" d="M32 11.5A22 6.5 0 0 0 32 24.5"/></svg>';

	// note: text (or a promise of it) for the card's footer, e.g. the date the data runs to; none if empty
	var overviewDrawn = 0;
	function overview(el, row, unit, type, note) {
		var draw = ++overviewDrawn, s = SUFFIX[unit];
		fetchJSON('site/overview-scale.json').then(function (scale) {
			if (draw !== overviewDrawn) return;          // a later choice has overtaken this one
			var games = parseInt(row.Games, 10);
			// The season links to the League page, the team to the Team page
			var h = '<div class="ov-head"><div><div class="ov-name">' + row.Player + '</div><div class="ov-sub">' +
				'<a href="league.html?' + $.param(withType({ season: row.Year }, type)) + '">' + row.Year +
				(typeOf(type) === 'playoffs' ? ' Playoffs' : '') + '</a> &middot; ' + teamsOf(row).map(function (t) { return teamLink(t, row.Year, type); }).join(' / ') +
				' &middot; ' + games + (games === 1 ? ' game' : ' games') + '</div></div>' +
				'<div class="ov-title">Offensive creation</div></div>' +
				'<div class="ov-row ov-colhead"><div></div><div>Volume</div><div>Value</div><div></div></div>';
			OVERVIEW.forEach(function (r) {
				var key = r.key + s, v = num(row, key);
				var ends = scale.ranges[key];
				var stat = 'rPC' + s;
				var ctx = r.key.replace(/ rPC$/, ''), u = num(row, ctx + ' creation usage');
				var top = r.lead ? scale.ranges['Total creation usage'][1] : scale.volume_top;
				h += '<div class="ov-row' + (r.lead ? ' ov-lead' : '') + (r.gap ? ' ov-gap' : '') + '">' +
					'<div class="ov-label">' + r.label + '</div><div class="ov-vtrack">' + (u === null ? '' :
					'<div class="ov-vfill" style="width:' + Math.min(100, 100 * u / top).toFixed(1) + '%' + volumeColour(ctx, row) + '"></div>') + '</div>';
				if (v === null || !ends) {
					h += '<div class="ov-track">' + ZERO_LINE + '</div><div class="ov-value ov-blank">&ndash;<span class="ov-stat">' +
						stat + '</span></div></div>';
					return;
				}
				h += valueBar(along(v, ends)) + '<div class="ov-value">' + (v > 0 ? '+' : '') + v.toFixed(2) +
					'<span class="ov-stat">' + stat + '</span></div></div>';
			});
			h += ceilingRow(row);
			h += '<div class="ov-foot"><div class="ov-foot-text"><div class="ov-note"></div><div class="ov-site">creatingbuckets.com</div></div>' +
				'<div class="ov-brand">' + LOGO + '<span>Creating Buckets</span></div></div>';
			$(el).html(h);
			Promise.resolve(note).then(function (text) {
				if (draw === overviewDrawn && text) $(el).find('.ov-note').text(text);
			});
		});
	}

	/* ------------------------------------------------------------------ *
	 *  Player Snapshot: most similar seasons                              *
	 * ------------------------------------------------------------------ */

	// Fills el with a heading and the 10 most similar players' closest seasons (site/{season}-similar.json,
	// from scripts/site/build_site_data.py, which has the method; always per game, whatever the page's units).
	// A player's other close seasons open under his row, smaller and gray. Empty if the season has no list.
	var similarDrawn = 0;
	function similar(el, row, type) {
		var draw = ++similarDrawn;
		$(el).empty();
		if (!row) return;
		fetchJSON('site/' + encodeURIComponent(row.Year) + TYPES[typeOf(type)].base + '-similar.json').then(function (lists) {
			var list = lists[row.Player];
			if (draw !== similarDrawn || !list) return;     // a later choice has overtaken this one, or no list
			$(el).html('<h3>Most similar seasons</h3><table class="snapshot-table similar-table"><thead><tr>' +
				'<th class="sim-rank"></th><th class="sim-player">Player</th><th class="sim-season">Season</th>' +
				'<th class="sim-score">Similarity<span class="sim-long"> score</span></th></tr></thead></table>');
			var body = $(el).find('table')[0].createTBody();
			function link(name, season, text) {
				return '<a href="' + snapshotURL(name, season, type) + '">' + text + '</a>';
			}
			function addRow(cls, cells, score) {
				var tr = body.insertRow();
				tr.className = cls;
				['sim-rank', 'sim-player', 'sim-season', 'sim-score'].forEach(function (c, i) {
					var td = tr.insertCell();
					td.className = c;
					td.innerHTML = i < 3 ? cells[i] : format(score, 'similar');
				});
				return tr;
			}
			list.forEach(function (p, i) {
				var name = p[0], best = p[1][0], more = p[1].slice(1);
				var tr = addRow('', [i + 1, link(name, best[0], name), best[0] + (more.length ?
					'<a href="#" class="expander" aria-expanded="false" aria-label="' + more.length + ' more of ' + name +
					'\'s seasons">+' + more.length + '</a>' : '')], best[1]);
				paint(tr.lastChild, best[1], 'similar', { min: 0, max: 100 });
				var kids = more.map(function (m) {
					var kid = addRow('sim-more', ['', '', link(name, m[0], m[0])], m[1]);
					kid.hidden = true;
					return kid;
				});
				$(tr).find('.expander').on('click', function (e) {
					e.preventDefault();
					var open = this.getAttribute('aria-expanded') !== 'true';
					this.setAttribute('aria-expanded', open);
					kids.forEach(function (k) { k.hidden = !open; });
				});
			});
		}, function () {});                                  // no file: no list
	}

	// Save the overview card el as a PNG named name.png, with link (the page's short address) in its footer
	function savePicture(el, name, link) {
		html2canvas(el, { scale: 3, backgroundColor: '#ffffff', onclone: function (doc) {
			var card = doc.getElementById(el.id), foot = card.querySelector('.ov-foot-text');
			$(card).addClass('ov-saved');
			if (!foot || !link) return;
			// One too long for its line goes on to a second after the name
			var $link = $('<div class="ov-link">').append(
				link.match(/^[^\/]+\/p\/[^\/]+\/|.+/g).map(function (part) { return $('<span>').text(part); }));
			// With a data date, the address has the line above it; without, it is beside the logo if it fits
			if ($(foot).find('.ov-note').text()) $(foot).addClass('ov-dated').before($link); else $(foot).append($link);
		} }).then(function (canvas) {
			var a = document.createElement('a');
			a.download = name.replace(/[^\w-]+/g, '-') + '.png';
			a.href = canvas.toDataURL('image/png');
			a.click();
		});
	}

	// "Copy link" buttons: copy this page's URL with the given query parameters
	function copyLink(page, params) {
		// relative to this page, so it works when the site lives in a folder (GitHub Pages)
		var url = new URL(page + '?' + $.param(params), window.location.href).href;
		navigator.clipboard.writeText(url).then(
			function () { alert('Link copied: ' + url); },
			function (err) { console.error('Could not copy text: ', err); }
		);
	}

	// The page's season type, from its URL (?type=playoffs; the title baseline: ?baseline=title)
	function pageType() {
		if (urlParam('type') === 'playoffs') return 'playoffs';
		return urlParam('baseline') === 'title' ? 'title' : 'regular';
	}

	// Query parameters with the season type added for the playoffs and the baseline for the title baseline
	// (the regular season and the league-wide baseline are the defaults)
	function withType(params, type) {
		if (typeOf(type) === 'playoffs') params.type = 'playoffs';
		if (typeOf(type) === 'title') params.baseline = 'title';
		return params;
	}

	// The Season type and Baseline menus, and the More options button (sel.type, sel.baseline: their selectors, default #typeSelect and
	// #baselineSelect): set to type, and change(new type) when either changes. The title baseline is for the
	// regular season only: the Baseline menu is off in the playoffs.
	function typeMenus(type, change, sel) {
		var $t = $((sel && sel.type) || '#typeSelect'), $b = $((sel && sel.baseline) || '#baselineSelect');
		var current;
		function set(t) {
			current = t;
			$t.val(t === 'playoffs' ? 'playoffs' : 'regular');
			$b.val(t === 'title' ? 'title' : 'league').prop('disabled', t === 'playoffs');
		}
		set(typeOf(type));
		if (BASELINE_ARTICLE) {
			$b.each(function () {
				if ($(this).next('.baseline-help').length) return;
				$('<a class="baseline-help" aria-label="What does this mean?" title="What does this mean?">?</a>')
					.attr('href', BASELINE_ARTICLE).insertAfter(this);
			});
			// On a phone the "?" is hidden (stat-tables.css) and the menu's last choice opens the article
			var phone = window.matchMedia('(max-width: 480px)');
			var about = function () {
				$b.find('option.baseline-about').remove();
				if (phone.matches) $b.append('<option class="baseline-about" value="about">What does this mean?</option>');
			};
			about();
			phone.addEventListener('change', about);
		}
		$t.add($b).on('change', function () {
			if ($(this).val() === 'about') {                 // the article: the menu keeps its choice
				$(this).val(current === 'title' ? 'title' : 'league');
				window.location.href = BASELINE_ARTICLE;
				return;
			}
			var t = $(this).is($t) ? $(this).val() : $t.first().val();
			var b = $(this).is($b) ? $(this).val() : $b.first().val();
			var next = t === 'playoffs' ? 'playoffs' : (b === 'title' ? 'title' : 'regular');
			set(next);
			fitHeads();
			change(next);
		});
		moreOptions();
	}

	// The menus most visitors can leave alone (Baseline and Units) sit behind each page's More options button
	// (.more-btn, .more-options). Closed, a menu that isn't at its first choice stays on screen, so the
	// numbers never depend on a choice out of sight. Whether they're open carries over to the other stats
	// pages and the next visit.
	function moreOptions() {
		var KEY = 'bucketsMoreOptions', $btn = $('.more-btn'), $box = $('.more-options');
		var open = false;
		try { open = localStorage.getItem(KEY) === 'open'; } catch (e) { /* no storage: closed */ }
		function draw() {
			$btn.attr('aria-expanded', open).text(open ? 'Fewer options' : 'More options');
			$box.each(function () {
				var shown = 0;
				$(this).children('.more-option').each(function () {
					var show = open || $(this).find('select')[0].selectedIndex > 0;
					$(this).prop('hidden', !show);
					shown += show;
				});
				$(this).prop('hidden', !shown);
			});
		}
		draw();
		$btn.on('click', function () {
			open = !open;
			try { localStorage.setItem(KEY, open ? 'open' : 'closed'); } catch (e) { /* this page only */ }
			draw();
		});
	}

	// Player Snapshot page for one player-season
	// A player's page: with a season, its Season tab; without, its Career tab
	function snapshotURL(name, season, type) {
		return 'player.html?' + $.param(withType({ player: name, season: season }, type));
	}

	// The same page's address in short, for the saved picture: creatingbuckets.com/p/jalen-brunson/2025-26, then
	// /playoffs or /title. p.html sends it on to the player's page
	function shortURL(name, season, type) {
		type = typeOf(type);
		return 'creatingbuckets.com/p/' + playerFile(name) + '/' + season + (type === 'regular' ? '' : '/' + type);
	}

	// A player's name as the index has it, from the name or its short form (jalen-brunson); '' if neither is there
	function findPlayer(name, players) {
		if (players[name]) return name;
		var file = playerFile(name);
		return Object.keys(players).find(function (n) { return playerFile(n) === file; }) || '';
	}

	// A player's name, linked to that player-season's snapshot
	function playerLink(name, season, type) {
		return '<a href="' + snapshotURL(name, season, type) + '">' + name + '</a>' +
			(window.BucketsEst ? BucketsEst.mark(name, season) : '');
	}

	function careerURL(name, type) {
		return 'player.html?' + $.param(withType({ player: name }, type));
	}

	function teamLink(team, season, type) {
		return '<a href="team.html?' + $.param(withType({ team: team, season: season }, type)) + '">' + team + '</a>';
	}

	// Every team he played for that season, in order (the CSVs' Teams: "CHI/SAC"). Tm is the last one
	function teamsOf(row) {
		return String(row.Teams || row.Tm || '').trim().split('/');
	}

	// "2TM" for a player with two teams in the season, opening a pop-up with a link to each
	function teamsButton(row, type, note) {
		var teams = teamsOf(row);
		return '<button type="button" class="teams-btn" aria-expanded="false" aria-label="' + teams.length + ' teams: ' +
			teams.join(', ') + '" data-teams="' + teams.join('/') + '" data-season="' + String(row.Year).trim() +
			'" data-type="' + typeOf(type) + '"' + (note ? ' data-note="' + note + '"' : '') + '>' + teams.length + 'TM</button>';
	}

	// The Tm column of the League, All seasons and Player Career tables. Sorts by what it shows; a search
	// finds a player by any of his teams. type: function returning the season type shown
	function teamColumn(type, width) {
		return {
			label: 'Tm', width: width,
			data: function (r) { var n = teamsOf(r).length; return n > 1 ? n + 'TM' : teamsOf(r)[0]; },
			render: function (d, how, r) {
				var teams = teamsOf(r);
				if (how === 'filter') return teams.length > 1 ? d + ' ' + teams.join(' ') : d;
				if (how !== 'display') return d;
				return teams.length > 1 ? teamsButton(r, type()) : teamLink(d, String(r.Year).trim(), type());
			}
		};
	}

	// The pop-up of a 2TM cell: shown on hover, or opened with a tap, a click or the keyboard, and then
	// open until a tap elsewhere or Escape. The same box as the footnotes' (site.js, site.css)
	(function () {
		var $tip = null, current = null, pinned = false, timer = null;

		function show(btn) {
			clearTimeout(timer);
			if (current === btn) return;
			hide();
			if (!$tip) {
				$tip = $('<div class="note-tip teams-tip" id="teams-tip" role="group" aria-label="Teams">').appendTo(document.body)
					.on('mouseenter', function () { clearTimeout(timer); })
					.on('mouseleave', hideSoon)
					.on('keydown', leave);
			}
			var d = btn.dataset;
			$tip.html(d.teams.split('/').map(function (t) { return teamLink(t, d.season, d.type); }).join(' ') +
				(d.note ? '<p>' + d.note + '</p>' : '')).prop('hidden', false);
			var tip = $tip[0], r = btn.getBoundingClientRect(), w = tip.offsetWidth, h = tip.offsetHeight;
			var vw = document.documentElement.clientWidth;
			var top = r.bottom + 6;
			if (top + h > window.innerHeight - 8 && r.top - h - 6 > 60) top = r.top - h - 6;
			tip.style.left = Math.max(8, Math.min(r.left + r.width / 2 - w / 2, vw - w - 8)) + window.scrollX + 'px';
			tip.style.top = top + window.scrollY + 'px';
			current = btn;
			btn.setAttribute('aria-expanded', 'true');
			btn.setAttribute('aria-controls', 'teams-tip');
		}
		function hide() {
			clearTimeout(timer);
			pinned = false;
			if (!current) return;
			$tip.prop('hidden', true);
			current.setAttribute('aria-expanded', 'false');
			current = null;
		}
		function hideSoon() {
			clearTimeout(timer);
			if (!pinned) timer = setTimeout(hide, 200);
		}
		// Tab past the last team (or back past the first) goes on from the cell, not from the end of the page
		function leave(e) {
			var links = $tip.find('a').get();
			if (e.key !== 'Tab' || document.activeElement !== links[e.shiftKey ? 0 : links.length - 1]) return;
			var btn = current;
			hide();
			btn.focus();
			if (e.shiftKey) e.preventDefault();
		}

		$(document)
			.on('mouseenter', '.teams-btn', function () { if (!pinned) show(this); })
			.on('mouseleave', '.teams-btn', hideSoon)
			.on('click', '.teams-btn', function (e) {
				if (current === this && pinned) { hide(); return; }
				show(this);
				pinned = true;
				if (e.detail === 0) $tip.find('a').first().trigger('focus');      // from the keyboard
			})
			.on('click', function (e) {
				if (current && !current.contains(e.target) && !$tip[0].contains(e.target)) hide();
			})
			.on('keydown', function (e) {
				if (e.key !== 'Escape' || !current) return;
				var btn = current, inside = $tip[0].contains(document.activeElement);
				hide();
				if (inside) btn.focus();
			});
		$(window).on('resize', hide);
		// The table scrolling sideways, or redrawn (its cells replaced), leaves the pop-up behind
		document.addEventListener('scroll', function (e) {
			if (current && e.target !== document && e.target.contains(current)) hide();
		}, true);
		$(document).on('draw.dt', hide);
	})();

	// A menu in a page heading (select.head-select, stat-tables.css) reads as the heading's text: it is
	// as wide as its current choice, not its longest one
	var measure = null;
	function fitHead(sel) {
		var text = sel.tagName === 'INPUT' ? sel.value || sel.placeholder
		         : sel.options[sel.selectedIndex] && sel.options[sel.selectedIndex].text;
		if (!text) return;
		var cs = getComputedStyle(sel);
		measure = measure || document.createElement('canvas').getContext('2d');
		measure.font = cs.fontStyle + ' ' + cs.fontWeight + ' ' + cs.fontSize + ' ' + cs.fontFamily;
		var w = measure.measureText(text).width + (parseFloat(cs.letterSpacing) || 0) * text.length +
			parseFloat(cs.paddingLeft) + parseFloat(cs.paddingRight) + 2;
		sel.style.width = Math.ceil(w) + 'px';
	}
	function fitHeads() {
		$('select.head-select, input.head-select').each(function () { fitHead(this); });
	}

	// A heading you can type a name into: it shows the current name; a tap or click empties it, ready to
	// type (the current name stays as the grey hint); typing lists up to 10 names that
	// match (accents ignored; names that start with it first, then a word that starts with it, then
	// any part), most recent players first. Pick with a click, or the arrow keys and Enter; Escape or
	// leaving the box puts the current name back.
	//   names(): [{ name, last }] (last: the player's latest season, for the order)
	//   pick(name): called with the chosen name
	function plainName(s) {
		return s.normalize('NFD').replace(/[\u0300-\u036f]/g, '').toLowerCase();
	}
	function headPicker(input, names, pick) {
		var $in = $(input), list = $('<ul class="pick-list" role="listbox" hidden>').insertAfter($in);
		var current = '', shown = [], at = -1;
		$in.attr({ role: 'combobox', 'aria-expanded': 'false', autocomplete: 'off', spellcheck: 'false' });

		function close() { list.prop('hidden', true); $in.attr('aria-expanded', 'false'); at = -1; }
		function restore() { close(); $in.val(current).attr('placeholder', 'Type a name'); fitHead(input); }
		function choose(name) {
			close();
			if (name && name !== current) { current = name; pick(name); }
			restore();
		}
		function find(q) {
			q = plainName(q).trim();
			if (!q) return [];
			return names().map(function (p) {
				var k = plainName(p.name);
				var rank = k.indexOf(q) === 0 ? 0 : (' ' + k).indexOf(' ' + q) >= 0 ? 1 : k.indexOf(q) >= 0 ? 2 : -1;
				return { p: p, rank: rank };
			}).filter(function (h) { return h.rank >= 0; }).sort(function (a, b) {
				return a.rank - b.rank || (b.p.last > a.p.last ? 1 : b.p.last < a.p.last ? -1 : a.p.name < b.p.name ? -1 : 1);
			}).slice(0, 10).map(function (h) { return h.p.name; });
		}
		function mark() {
			list.children().each(function (i) { $(this).attr('aria-selected', i === at); });
		}
		function render() {
			shown = find($in.val());
			at = shown.length ? 0 : -1;
			list.empty();
			if (!$in.val().trim()) { close(); return; }
			if (!shown.length) list.append('<li class="pick-none">No player found</li>');
			shown.forEach(function (name) {
				$('<li role="option">').text(name).on('mousedown', function (e) {
					e.preventDefault();                  // keep the box from losing focus first
					choose(name);
				}).appendTo(list);
			});
			mark();
			list.prop('hidden', false);
			$in.attr('aria-expanded', 'true');
		}

		$in.on('focus', function () { $in.attr('placeholder', current).val(''); fitHead(input); })
			.on('input', function () { fitHead(input); render(); })
			.on('blur', restore)
			.on('keydown', function (e) {
				if (e.key === 'ArrowDown' || e.key === 'ArrowUp') {
					if (!shown.length) return;
					e.preventDefault();
					at = (at + (e.key === 'ArrowDown' ? 1 : shown.length - 1)) % shown.length;
					mark();
				} else if (e.key === 'Enter') {
					e.preventDefault();
					if (at >= 0) choose(shown[at]);
					input.blur();
				} else if (e.key === 'Escape') {
					input.blur();
				}
			});

		return {
			set: function (name) { current = name; if (document.activeElement !== input) restore(); }
		};
	}
	$(document).on('change', 'select.head-select', function () { fitHead(this); });
	$(window).on('resize', fitHeads);
	if (document.fonts) document.fonts.ready.then(fitHeads);

	window.BucketsTables = {
		create: create,
		shortNames: shortNames,
		fitHeads: fitHeads,
		headPicker: headPicker,
		seasonText: seasonText,
		views: VIEWS,
		hasShooting: function (view) { return !!SHOOTING[view]; },
		urlParam: urlParam,
		types: TYPES,
		typeOf: typeOf,
		pageType: pageType,
		withType: withType,
		typeMenus: typeMenus,
		loadCSV: loadCSV,
		loadIndex: loadIndex,
		loadPlayer: loadPlayer,
		loadSeason: loadSeason,
		loadPeaks: loadPeaks,
		copyLink: copyLink,
		playerLink: playerLink,
		snapshotURL: snapshotURL,
		shortURL: shortURL,
		findPlayer: findPlayer,
		careerURL: careerURL,
		teamLink: teamLink,
		teamsOf: teamsOf,
		teamsButton: teamsButton,
		teamColumn: teamColumn,
		snapshot: snapshot,
		overview: overview,
		similar: similar,
		savePicture: savePicture
	};
})(jQuery);
