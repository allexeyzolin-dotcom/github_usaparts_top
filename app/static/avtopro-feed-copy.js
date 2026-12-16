document.querySelectorAll('[data-copy-feed]').forEach(button => {
  const input = document.getElementById(button.dataset.copyFeed);
  const status = document.getElementById(button.getAttribute('aria-describedby'));
  const label = button.textContent;
  let resetTimer;

  button.addEventListener('click', async () => {
    clearTimeout(resetTimer);
    try {
      await navigator.clipboard.writeText(input.value);
      button.textContent = 'Скопійовано';
      status.textContent = 'Посилання скопійовано.';
      resetTimer = setTimeout(() => {
        button.textContent = label;
        status.textContent = '';
      }, 2200);
    } catch {
      button.textContent = label;
      input.focus();
      input.select();
      status.textContent = 'Скопіюйте виділене посилання вручну.';
    }
  });
});
