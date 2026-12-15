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
