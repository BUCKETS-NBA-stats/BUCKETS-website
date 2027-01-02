// The bar at the top of every page (partials/header.html, copied into each page by
// scripts/site/build_nav.py): marks the page's section and page, opens the lists of pages under Stats
// and Guide, and finds a player or team by name. window.BucketsTeams has each team's name.
//
// Each page says which section of the main menu it belongs to with <body data-section="...">:
// stats, insights, guide or about (the homepage has none).
(function () {
	'use strict';

	// The page's file name; the published site's addresses leave out .html
	var PAGE = decodeURIComponent(location.pathname.split('/').pop() || 'index.html').replace(/(\.html)?$/, '.html');
	var INDEX = 'assets/data/site/index.json';
	var MAX = 8;

	// Every team in the data (2005-06 on): abbreviation, name, other words to find it by, and, for a
	// team that no longer plays under that abbreviation, its last season. The Charlotte Bobcats
	// became the Hornets in 2014-15 under the same abbreviation.
	var TEAMS = [
		['ATL', 'Atlanta Hawks'], ['BOS', 'Boston Celtics'], ['BKN', 'Brooklyn Nets'],
		['CHA', 'Charlotte Hornets', 'bobcats'], ['CHI', 'Chicago Bulls'], ['CLE', 'Cleveland Cavaliers', 'cavs'],
		['DAL', 'Dallas Mavericks', 'mavs'], ['DEN', 'Denver Nuggets'], ['DET', 'Detroit Pistons'],
		['GSW', 'Golden State Warriors'], ['HOU', 'Houston Rockets'], ['IND', 'Indiana Pacers'],
		['LAC', 'LA Clippers', 'los angeles'], ['LAL', 'Los Angeles Lakers', 'la'], ['MEM', 'Memphis Grizzlies'],
		['MIA', 'Miami Heat'], ['MIL', 'Milwaukee Bucks'], ['MIN', 'Minnesota Timberwolves', 'wolves'],
		['NOP', 'New Orleans Pelicans'], ['NYK', 'New York Knicks'], ['OKC', 'Oklahoma City Thunder'],
		['ORL', 'Orlando Magic'], ['PHI', 'Philadelphia 76ers', 'sixers'], ['PHX', 'Phoenix Suns'],
		['POR', 'Portland Trail Blazers', 'blazers'], ['SAC', 'Sacramento Kings'], ['SAS', 'San Antonio Spurs'],
		['TOR', 'Toronto Raptors'], ['UTA', 'Utah Jazz'], ['WAS', 'Washington Wizards'],
		['NJN', 'New Jersey Nets', '', '2011-12'], ['SEA', 'Seattle SuperSonics', 'sonics', '2007-08'],
		['NOH', 'New Orleans Hornets', '', '2012-13'], ['NOK', 'New Orleans/Oklahoma City Hornets', '', '2006-07']
	].map(function (t) { return { abbr: t[0], name: t[1], also: t[2] || '', last: t[3] || '' }; });

	window.BucketsTeams = {
		// The team's name in a season (the abbreviation if it isn't one we know)
		name: function (abbr, season) {
			if (abbr === 'CHA' && season && season < '2014-15') return 'Charlotte Bobcats';
			var t = TEAMS.find(function (x) { return x.abbr === abbr; });
			return t ? t.name : abbr;
		}
	};

	function fileOf(href) {
		return decodeURIComponent(href.split(/[?#]/)[0].split('/').pop());
	}

	// The theme holds back animations until the page has loaded
	window.addEventListener('load', function () {
		setTimeout(function () { document.body.classList.remove('is-preload'); }, 100);
	});

	function markCurrent() {
		var section = document.body.getAttribute('data-section');
		document.querySelectorAll('.bar-main [data-section]').forEach(function (a) {
			if (a.getAttribute('data-section') === section) a.setAttribute('aria-current', 'true');
		});
		// The Player page also answers for the old Player snapshot address
		var page = PAGE === 'snapshot.html' ? 'player.html' : PAGE;
		document.querySelectorAll('.bar-sub a').forEach(function (a) {
			if (fileOf(a.getAttribute('href')) === page) a.setAttribute('aria-current', 'page');
		});
	}

	// Stats and Guide each open a list of pages, one at a time; a click anywhere else or Escape closes it
	function menus() {
		var drops = Array.from(document.querySelectorAll('.bar-drop'));
		function set(drop, open) {
			drop.querySelector('.bar-drop-btn').setAttribute('aria-expanded', open);
			drop.querySelector('.bar-sub').classList.toggle('is-open', open);
		}
		function closeBut(keep) {
			drops.forEach(function (d) { if (d !== keep) set(d, false); });
		}
		drops.forEach(function (d) {
			var btn = d.querySelector('.bar-drop-btn');
			btn.addEventListener('click', function () { set(d, btn.getAttribute('aria-expanded') !== 'true'); });
		});
		document.addEventListener('click', function (e) { closeBut(e.target.closest('.bar-drop')); });
		document.addEventListener('keydown', function (e) { if (e.key === 'Escape') closeBut(null); });
	}

	// The bar's height, for what sits just under it (table headings, links to a place on a page)
	function barHeight() {
		var bar = document.querySelector('.site-bar');
		if (bar) document.documentElement.style.setProperty('--bar-h', bar.getBoundingClientRect().height + 'px');
	}

	/* ------------------------------------------------------------------ *
	 *  Player search                                                      *
	 * ------------------------------------------------------------------ */

	// Lower case without accents, so "jokic" finds "Jokic" and "doncic" finds "Doncic"
	function plain(s) {
		return s.normalize('NFD').replace(/[\u0300-\u036f]/g, '').toLowerCase().replace(/[^a-z0-9 ]+/g, '');
	}

	function search() {
		var box = document.getElementById('siteSearch'), list = document.getElementById('siteSearchResults');
		if (!box || !list) return;
		var players = null, loading = null, shown = [], at = -1;
		var teams = TEAMS.map(function (t) {
			return { name: t.name, team: t.abbr, key: plain(t.name), also: plain(t.abbr + ' ' + t.also), last: t.last };
		});

		function load() {
			if (!loading) {
				loading = fetch(INDEX, { cache: 'no-cache' }).then(function (r) { return r.json(); }).then(function (index) {
					players = Object.keys(index.players).map(function (name) {
						var seasons = index.players[name];
						return { name: name, key: plain(name), last: seasons[seasons.length - 1] };
					});
				}).catch(function () { loading = null; });
			}
			return loading;
		}

		// Names that start with what was typed come first, then names with a word that starts with it,
		// then names that contain it; within each, teams first, then the most recent players. A team
		// also answers to its abbreviation and nickname ("okc", "sixers").
		function rankOf(key, q) {
			return key.indexOf(q) === 0 ? 0 : (' ' + key).indexOf(' ' + q) >= 0 ? 1 : key.indexOf(q) >= 0 ? 2 : -1;
		}
		function find(q) {
			q = plain(q).trim();
			if (!q) return [];
			var hits = [];
			teams.forEach(function (t) {
				var rank = rankOf(t.key, q);
				if (rank < 0 && (' ' + t.also + ' ').indexOf(' ' + q) >= 0) rank = 0;
				if (rank >= 0) hits.push({ p: t, rank: rank, team: 1 });
			});
			(players || []).forEach(function (p) {
				var rank = rankOf(p.key, q);
				if (rank >= 0) hits.push({ p: p, rank: rank, team: 0 });
			});
			hits.sort(function (a, b) {
				return a.rank - b.rank || b.team - a.team ||
					(b.p.last > a.p.last ? 1 : b.p.last < a.p.last ? -1 : a.p.name < b.p.name ? -1 : 1);
			});
			return hits.slice(0, MAX).map(function (h) { return h.p; });
		}

		function url(p) {
			if (p.team) return 'team.html?team=' + p.team + (p.last ? '&season=' + p.last : '');
			return 'player.html?player=' + encodeURIComponent(p.name).replace(/%20/g, '+');
		}

		function close() {
			list.hidden = true;
			box.setAttribute('aria-expanded', 'false');
			at = -1;
		}

		function render() {
			shown = find(box.value);
			at = -1;
			list.innerHTML = '';
			if (!box.value.trim()) { close(); return; }
			if (!shown.length) {
				list.innerHTML = '<li class="bar-none">No player or team found</li>';
			}
			shown.forEach(function (p, i) {
				var li = document.createElement('li'), a = document.createElement('a');
				li.setAttribute('role', 'option');
				a.href = url(p);
				a.textContent = p.name;
				li.appendChild(a);
				list.appendChild(li);
			});
			list.hidden = false;
			box.setAttribute('aria-expanded', 'true');
		}

		function highlight(i) {
			var items = list.querySelectorAll('li[role="option"]');
			if (!items.length) return;
			at = (i + items.length) % items.length;
			items.forEach(function (li, j) { li.classList.toggle('is-active', j === at); });
		}

		box.addEventListener('focus', load);
		box.addEventListener('input', function () {
			if (players) render(); else { render(); load().then(render); }
		});
		box.addEventListener('keydown', function (e) {
			if (e.key === 'ArrowDown') { e.preventDefault(); highlight(at + 1); }
			else if (e.key === 'ArrowUp') { e.preventDefault(); highlight(at - 1); }
			else if (e.key === 'Escape') { close(); }
			else if (e.key === 'Enter') {
				var p = shown[at >= 0 ? at : 0];
				if (p) { e.preventDefault(); location.href = url(p); }
			}
		});
		document.addEventListener('click', function (e) {
			if (!e.target.closest('.bar-search')) close();
		});
	}

	// Articles: a chart opens full size when tapped, so its labels can be read on a phone
	function charts() {
		if (document.body.getAttribute('data-section') !== 'insights') return;
		document.querySelectorAll('#main figure img').forEach(function (img) {
			if (img.closest('a')) return;
			var a = document.createElement('a');
			a.href = img.getAttribute('src');
			a.target = '_blank';
			a.rel = 'noopener';
			a.className = 'chart-link';
			a.title = 'Open full size';
			img.parentNode.insertBefore(a, img);
			a.appendChild(img);
		});
	}

	// Footnotes: a note's marker shows the note beside it, on hover or tap, instead of jumping to the
	// bottom of the page. A page writes them as <sup><a href="#footnote-1">1</a></sup> in the text and
	// <p id="footnote-1"><small>1. ...</small></p> at the end; the notes at the end show only without
	// this script.
	function footnotes() {
		var links = document.querySelectorAll('sup a[href^="#footnote-"]');
		if (!links.length) return;
		var tip = document.createElement('div');
		tip.className = 'note-tip';
		tip.id = 'note-tip';
		tip.setAttribute('role', 'tooltip');
		tip.hidden = true;
		document.body.appendChild(tip);
		var current = null, pinned = false, timer = null;

		function noteFor(a) {
			return document.getElementById(a.getAttribute('href').slice(1));
		}
		function show(a) {
			var note = noteFor(a);
			if (!note) return;
			clearTimeout(timer);
			var inner = note.querySelector('small') || note;
			tip.innerHTML = inner.innerHTML.replace(/^\s*\d+\.\s*/, '');
			tip.hidden = false;
			var vw = document.documentElement.clientWidth, vh = window.innerHeight;
			tip.style.maxWidth = Math.min(352, vw - 28) + 'px';
			var r = a.getBoundingClientRect(), w = tip.offsetWidth, h = tip.offsetHeight;
			var left = Math.max(14, Math.min(r.left + r.width / 2 - w / 2, vw - w - 14));
			var top = r.bottom + 8;
			if (top + h > vh - 8 && r.top - h - 8 > 60) top = r.top - h - 8;
			tip.style.left = (left + window.scrollX) + 'px';
			tip.style.top = (top + window.scrollY) + 'px';
			if (current && current !== a) current.removeAttribute('aria-describedby');
			current = a;
			a.setAttribute('aria-describedby', 'note-tip');
		}
		function hide() {
			clearTimeout(timer);
			tip.hidden = true;
			pinned = false;
			if (current) current.removeAttribute('aria-describedby');
			current = null;
		}
		function hideSoon() {
			if (pinned) return;
			clearTimeout(timer);
			timer = setTimeout(hide, 150);
		}

		links.forEach(function (a) {
			a.addEventListener('mouseenter', function () { if (!pinned) show(a); });
			a.addEventListener('mouseleave', hideSoon);
			a.addEventListener('click', function (e) {
				e.preventDefault();
				if (current === a && !tip.hidden && pinned) { hide(); return; }
				show(a);
				pinned = true;
			});
		});
		tip.addEventListener('mouseenter', function () { clearTimeout(timer); });
		tip.addEventListener('mouseleave', hideSoon);
		document.addEventListener('click', function (e) {
			if (tip.hidden || tip.contains(e.target) || (current && current.contains(e.target))) return;
			hide();
		});
		document.addEventListener('keydown', function (e) { if (e.key === 'Escape') hide(); });
		window.addEventListener('resize', hide);

		// The notes at the end, and a rule just above them, are shown beside their markers instead
		var notes = [];
		links.forEach(function (a) {
			var n = noteFor(a);
			if (n && notes.indexOf(n) < 0) notes.push(n);
		});
		notes.forEach(function (n) { n.hidden = true; });
		var prev = notes.length && notes[0].previousElementSibling;
		if (prev && prev.tagName === 'HR') {
			var el = prev.nextElementSibling, onlyNotes = true;
			for (; el; el = el.nextElementSibling) if (notes.indexOf(el) < 0) onlyNotes = false;
			if (onlyNotes) prev.hidden = true;
		}
	}

	// Article tables wider than the page: fade the right edge while there is more to scroll to
	function tableFade() {
		if (document.body.getAttribute('data-section') !== 'insights') return;
		var wraps = document.querySelectorAll('.table-wrapper');
		function mark() {
			wraps.forEach(function (w) {
				w.classList.toggle('more-right', w.scrollLeft + w.clientWidth < w.scrollWidth - 6);
			});
		}
		wraps.forEach(function (w) { w.addEventListener('scroll', mark, { passive: true }); });
		window.addEventListener('resize', mark);
		mark();
	}

	function start() {
		barHeight();
		if (document.fonts) document.fonts.ready.then(barHeight);   // the menu can wrap differently until the site's font loads
		window.addEventListener('resize', barHeight);
		markCurrent();
		menus();
		search();
		charts();
		footnotes();
		tableFade();
	}

	if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', start);
	else start();
})();
