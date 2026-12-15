// Docs site behaviour: theme switch, mobile menu, previous/next links. No dependencies.
(function () {
  var root = document.documentElement;

  var themeBtn = document.querySelector('.theme-btn');
  if (themeBtn) themeBtn.addEventListener('click', function () {
    var night = root.getAttribute('data-theme') === 'night';
    if (night) root.removeAttribute('data-theme'); else root.setAttribute('data-theme', 'night');
    try { if (night) localStorage.removeItem('theme'); else localStorage.setItem('theme', 'night'); } catch (e) {}
  });

  var toggle = document.querySelector('.nav-toggle'), side = document.getElementById('sidebar');
  if (toggle && side) toggle.addEventListener('click', function () {
    var open = side.classList.toggle('open');
    toggle.setAttribute('aria-expanded', open ? 'true' : 'false');
  });

  var shell = document.querySelector('.nav-shell');
  function onScroll() { if (shell) shell.classList.toggle('scrolled', window.scrollY > 8); }
  onScroll(); window.addEventListener('scroll', onScroll, { passive: true });

  // The brand mark follows the moon, exactly as on saraswatisystems.com: today's tithi
  // (lunar day, 1-30) picks one of 30 marks; the back face of the coin is the ananta mark.
  // tithi = floor(((moon longitude - sun longitude) mod 360) / 12) + 1
  function tithiNow(date) {
    var rad = Math.PI / 180, d = date.getTime() / 86400000 + 2440587.5 - 2451545.0;
    function norm(x) { return ((x % 360) + 360) % 360; }
    var g = norm(357.529 + 0.98560028 * d);
    var sun = norm(280.459 + 0.98564736 * d + 1.915 * Math.sin(g * rad) + 0.020 * Math.sin(2 * g * rad));
    var Lm = norm(218.316 + 13.176396 * d), Mm = norm(134.963 + 13.064993 * d);
    var D = norm(297.850 + 12.190749 * d), F = norm(93.272 + 13.229350 * d);
    var moon = norm(Lm + 6.289 * Math.sin(Mm * rad) + 1.274 * Math.sin((2 * D - Mm) * rad)
      + 0.658 * Math.sin(2 * D * rad) + 0.214 * Math.sin(2 * Mm * rad)
      - 0.186 * Math.sin(g * rad) - 0.114 * Math.sin(2 * F * rad));
    return Math.floor(norm(moon - sun) / 12) + 1;
  }
  try {
    var base = root.getAttribute('data-base') || 'assets/', n = tithiNow(new Date());
    Array.prototype.forEach.call(document.querySelectorAll('.brand-mark:not(.ananta-mark)'), function (img) { img.src = base + 'tithi/' + n + '.svg'; });
    Array.prototype.forEach.call(document.querySelectorAll('.ananta-mark'), function (img) { img.src = base + 'ananta/' + n + '.svg'; });
    var icon = document.querySelector('link[rel="icon"]');
    if (icon) icon.href = base + 'tithi/' + n + '.svg';
  } catch (e) {}

  // Logo coin: turn over once per visit to show both faces; afterwards on hover (CSS).
  var coin = document.querySelector('.brand-flip');
  if (coin && !window.matchMedia('(prefers-reduced-motion: reduce)').matches) {
    var seen = false;
    try { seen = sessionStorage.getItem('coin-seen') === '1'; sessionStorage.setItem('coin-seen', '1'); } catch (e) {}
    if (!seen) {
      setTimeout(function () { coin.classList.add('flipped'); }, 900);
      setTimeout(function () { coin.classList.remove('flipped'); }, 2900);
    }
  }

  // Previous / next, in sidebar order.
  var links = side ? Array.prototype.slice.call(side.querySelectorAll('a')) : [];
  var here = links.findIndex(function (a) { return a.getAttribute('aria-current') === 'page'; });
  var pager = document.querySelector('.pager');
  if (pager && here >= 0) {
    [[here - 1, 'prev', 'Previous'], [here + 1, 'next', 'Next']].forEach(function (p) {
      var a = links[p[0]]; if (!a) return;
      var el = document.createElement('a');
      el.className = p[1]; el.href = a.href;
      var k = document.createElement('span'); k.className = 'k'; k.textContent = p[2];
      var t = document.createElement('span'); t.className = 't'; t.textContent = a.textContent;
      el.appendChild(k); el.appendChild(t); pager.appendChild(el);
    });
  }
  var cur = side && side.querySelector('[aria-current="page"]');
  if (cur && cur.scrollIntoView && side.scrollHeight > side.clientHeight) cur.scrollIntoView({ block: 'center' });

  // Wide tables scroll inside their own box instead of stretching the page.
  Array.prototype.forEach.call(document.querySelectorAll('.prose > table'), function (t) {
    var w = document.createElement('div'); w.className = 'table-wrap';
    t.parentNode.insertBefore(w, t); w.appendChild(t);
  });
})();
