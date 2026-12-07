// Marks player-seasons whose play-type data is partly estimated. From 2024-25 on, NBA.com doesn't
// publish some play types (spot-ups, transition, and usually cuts, putbacks and misc) for the later
// team of a traded player, so we estimate those plays. The "Estimated play-type share" column of the
// combined CSV says how much of the player's play-type data is estimated.
//   BucketsEst.load(rows)           after the CSV is parsed
//   BucketsEst.mark(player, year)   HTML to put after a player's name ('' if nothing is estimated)
//   BucketsEst.note()               HTML for the note under a table
(function () {
	var map = new Map();
	var COL = "Estimated play-type share";
	var LINK = "methodology.html#appendix-missing-play-type-rows";

	function key(player, year) { return String(player).trim() + "|" + String(year).trim(); }

	var css = document.createElement("style");
	css.textContent = ".est-mark{cursor:help;font-size:0.75em;margin-left:1px}" +
		".est-note{font-size:0.8em;margin:0.5em 0 1.5em 0;opacity:0.85}";
	document.head.appendChild(css);

	window.BucketsEst = {
		load: function (rows) {
			map.clear();
			rows.forEach(function (r) {
				var v = parseFloat(r[COL]);
				if (v > 0 && r.Player && r.Year) map.set(key(r.Player, r.Year), v);
			});
		},
		share: function (player, year) { return map.get(key(player, year)) || 0; },
		mark: function (player, year) {
			var v = map.get(key(player, year));
			if (!v) return "";
			var pct = v < 1 ? "under 1" : Math.round(v);
			return ' <sup class="est-mark" title="Partly estimated: ' + pct + '% of this player\'s ' +
				'play-type data. NBA.com doesn\'t publish some play types for a traded player\'s later team, ' +
				'so we estimate them.">&dagger;</sup>';
		},
		note: function () {
			return '<p class="est-note"><sup>&dagger;</sup> Traded player with partly estimated play-type data: ' +
				'from 2024-25 on, NBA.com doesn\'t publish some play types for a traded player\'s later team, ' +
				'so we estimate them. Hover over the mark for how much. <a href="' + LINK + '">More</a></p>';
		},
		// Puts the note under the table and shows it only while a marked player is on screen
		watch: function (tableSel) {
			var $t = window.jQuery && jQuery(tableSel);
			if (!$t || !$t.length) return;
			var id = "est-note-" + $t.attr("id"), html = this.note();
			$t.on("draw.dt", function () {
				if (!document.getElementById(id)) {
					// after the scrolling container or DataTables' wrapper, so it sits below the paging
					var $wrap = $t.closest(".table-container");
					if (!$wrap.length) $wrap = $t.closest(".dt-container, .dataTables_wrapper");
					if (!$wrap.length) $wrap = $t;
					jQuery('<div id="' + id + '" style="display:none"></div>').html(html).insertAfter($wrap);
				}
				jQuery("#" + id).toggle($t.find(".est-mark").length > 0);
			});
		}
	};
})();
