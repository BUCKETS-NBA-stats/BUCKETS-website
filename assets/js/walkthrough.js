// The slideshow on the "Our stats" page: how to read one player-season, a step at a time. The page holds the
// text; this file draws the Player page's Season tab, a part at a time, as it looks on the same screen.
//
//   <div class="walk" data-player="Jalen Brunson" data-season="2025-26">
//     <ol class="walk-steps">
//       <li data-show="card" data-focus="strengths"> <h3>...</h3> <p>...</p> </li>
//       <li data-show="table" data-part="1" data-focus="onball"> ... </li>
//     </ol>
//     <div class="walk-stage"></div>
//     <div class="walk-nav"></div>
//   </div>
//
// data-show   "card" (the player's card), "table" (the Summary table) or "similar" (the most similar seasons).
//             On a wide screen the card and the similar seasons are side by side, as on the Player page, and
//             the similar seasons are faded until their step, where the step's list takes the card's place
// data-part   the table's columns the step is about: 0 value, 1 drivers, 2 shot distribution. Where the screen
//             is too narrow for them all, the table opens on that part (stat-tables.js, snapshotSwitch)
// data-focus  the rows to point out, the rest faded: a name from ROWS, or none for all of them
// data-whole  with data-part: open on that part, but leave the whole table in full colour
// data-also   one more number to point out, on the Overall row: its column's name ("FT%", which only that row has)
//
// Needs jQuery, Papa Parse and stat-tables.js. Without this script the steps read as a plain list.
$(function () {
	'use strict';

	// The card's and the table's rows, in order: Overall, the five contexts, Scoring, Playmaking (and, on the
	// card, the Ceiling factor)
	var ROWS = { overall: [0], onball: [1], transition: [5], strengths: [1, 2], weaknesses: [3, 4, 5], components: [6, 7, 8] };
	// The button that opens each part of the table, among snapshotSwitch's (PARTS)
	var BUTTON = [0, 1, 3];

	$('.walk').each(function () {
		var T = BucketsTables, $walk = $(this), $stage = $walk.find('.walk-stage');
		var $steps = $walk.find('.walk-steps > li'), at = 0;
		var player = $walk.data('player'), season = $walk.data('season');

		var $pics = {
			card: $('<div class="walk-pic walk-card"><div class="overview-card"></div></div>'),
			table: $('<div class="walk-pic walk-table"><div class="snapshot-summary"><h3>Summary</h3>' +
				'<div class="table-container" style="overflow-x: auto;"><table id="contextsTable" class="snapshot-table"></table></div>' +
				'<p class="shooting-note">Shot distribution by context is <a href="methodology.html#appendix-how-we-handle-gaps-in-data-sources">estimated</a>.</p>' +
				'</div></div>'),
			similar: $('<div class="walk-pic walk-similar"></div>')
		};
		var $list = $('<div class="walk-list"></div>').append($steps.filter('[data-show="similar"]').find('ul').clone());
		$stage.append($pics.card, $list, $pics.similar, $pics.table);

		var $back = $('<button type="button">Back</button>'), $next = $('<button type="button" class="primary">Next</button>');
		var $count = $('<span class="walk-count" aria-live="polite"></span>');
		$walk.find('.walk-nav').append($back, $count, $next);
		$walk.addClass('is-ready');

		function off(focus, i) { return !!focus && ROWS[focus].indexOf(i) < 0; }
		// Fade the rows and columns the step isn't about
		function point($step) {
			var focus = $step.data('focus'), part = $step.is('[data-whole]') ? undefined : $step.data('part'), also = $step.data('also');
			$pics.card.find('.ov-row:not(.ov-colhead)').each(function (i) { $(this).toggleClass('walk-faded', off(focus, i)); });
			$pics.table.find('tbody tr').each(function (i) {
				$(this).children().each(function () {
					var other = part !== undefined && !$(this).is('.row-label, .grp-' + part);
					$(this).toggleClass('walk-faded', off(focus, i) || other);
				});
			});
			if (also) {
				// The second header row names every column but the first (the rows' names)
				var col = $pics.table.find('thead tr').last().children().filter(function () { return $(this).text().trim() === also; }).index();
				var $row = $pics.table.find('tbody tr').first().children();
				if (col >= 0) $row.eq(0).add($row.eq(col + 1)).removeClass('walk-faded');
			}
		}
		function show(i) {
			at = Math.max(0, Math.min(i, $steps.length - 1));
			var $step = $steps.eq(at), pic = $step.data('show'), part = $step.data('part');
			$steps.each(function (j) { $(this).toggleClass('is-on', j === at); });
			$stage.toggleClass('on-table', pic === 'table').toggleClass('on-similar', pic === 'similar');
			$.each($pics, function (name, $p) { $p.toggleClass('is-on', name === pic).toggleClass('walk-faded', name !== pic); });
			if (part !== undefined) $pics.table.find('.group-switch button').eq(BUTTON[part]).trigger('click');
			point($step);
			$count.text((at + 1) + ' of ' + $steps.length);
			$back.prop('disabled', at === 0);
			$next.prop('disabled', at === $steps.length - 1);
		}
		// Move to a step. Where the slideshow doesn't all fit on the screen, its top moves up to the site's bar,
		// so the text and the rows it points out are both in view
		function go(i) {
			show(i);
			var box = $walk[0].getBoundingClientRect();
			if (box.top < 60 || box.bottom > window.innerHeight) $walk[0].scrollIntoView({ block: 'start' });
		}
		$back.on('click', function () { go(at - 1); });
		$next.on('click', function () { go(at + 1); });
		$walk.attr('tabindex', 0).on('keydown', function (e) {
			if (e.key === 'ArrowRight') go(at + 1);
			if (e.key === 'ArrowLeft') go(at - 1);
		});
		// A sideways swipe on a phone moves a step too, except over the table, where it scrolls the columns
		var x0 = null, y0 = null;
		this.addEventListener('touchstart', function (e) {
			x0 = $(e.target).closest('.table-container, .group-switch').length ? null : e.touches[0].clientX;
			y0 = e.touches[0].clientY;
		}, { passive: true });
		this.addEventListener('touchend', function (e) {
			if (x0 === null) return;
			var dx = e.changedTouches[0].clientX - x0, dy = e.changedTouches[0].clientY - y0;
			x0 = null;
			if (Math.abs(dx) > 50 && Math.abs(dx) > 2 * Math.abs(dy)) go(at + (dx < 0 ? 1 : -1));
		}, { passive: true });
		show(0);

		T.loadPlayer(player, function (rows) {
			var row = rows.find(function (r) { return r.Player === player && r.Year.trim() === season; });
			if (!row) return;
			T.snapshot('#contextsTable', row, 'per game');
			T.overview($pics.card.find('.overview-card')[0], row, 'per game', 'regular');
			T.similar($pics.similar[0], row, 'regular');
			// The card is drawn once its scale has loaded: point out the step's rows then
			new MutationObserver(function () { show(at); }).observe($pics.card.find('.overview-card')[0], { childList: true });
			show(at);
		}, 'regular');
	});
});
