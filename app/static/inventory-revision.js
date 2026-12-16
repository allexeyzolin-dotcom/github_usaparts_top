(() => {
  const root = document.getElementById('inventory-revision');
  if (!root) return;
  const input = document.getElementById('revision-number');
  const results = document.getElementById('revision-results');
  const searchStatus = document.getElementById('revision-search-status');
  const editor = document.getElementById('revision-editor');
  const form = document.getElementById('revision-card-form');
  const saveButton = document.getElementById('revision-save');
  const saveStatus = document.getElementById('revision-save-status');
  const choice = document.getElementById('revision-choice');
  const pageCards = JSON.parse(document.getElementById('revision-page-cards').textContent);
  const guaranteed = form.elements.guaranteed;
  const crossFields = document.getElementById('revision-cross-offers');
  const crossRows = document.getElementById('revision-cross-rows');
  const guaranteedScope = root.dataset.scope === 'guaranteed';
  let controller, searchTimer, state, busy = false, choiceResolver;
  const textFields = ['part_number', 'name', 'brand', 'producer_type', 'part_condition', 'price_usd', 'barcode',
    'warehouse_name', 'location', 'description', 'youtube_url', 'cross_numbers'];
  function requestId() {
    if (crypto.randomUUID) return crypto.randomUUID();
    // Local warehouse addresses may use HTTP; getRandomValues is also available there.
    const bytes = crypto.getRandomValues(new Uint8Array(16));
    bytes[6] = (bytes[6] & 15) | 64; bytes[8] = (bytes[8] & 63) | 128;
    const hex = Array.from(bytes, value => value.toString(16).padStart(2, '0')).join('');
    return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
  }

  function ask(title, message, actions, items = []) {
    document.getElementById('revision-choice-title').textContent = title;
    document.getElementById('revision-choice-text').textContent = message;
    const options = document.getElementById('revision-choice-items');
    const buttons = document.getElementById('revision-choice-actions');
    options.replaceChildren(); buttons.replaceChildren();
    items.forEach((item, index) => {
      const label = document.createElement('label');
      label.className = 'revision-choice-option';
      const radio = document.createElement('input');
      radio.type = 'radio'; radio.name = 'revision-target'; radio.value = item.id;
      radio.checked = index === 0;
      label.append(radio, document.createTextNode(`#${item.id} · ${item.part_number} · ${item.name} · ${item.qty} шт.${item.created_by ? ' · Додав: ' + item.created_by : ''}${item.warehouse_name ? ' · ' + item.warehouse_name : ''}${item.location ? ' / ' + item.location : ''}`));
      options.append(label);
    });
    [...actions, { value: 'cancel', label: 'Скасувати' }].forEach(action => {
      const button = document.createElement('button');
      button.type = 'button'; button.className = 'btn ' + (action.primary ? 'primary' : 'ghost');
      button.textContent = action.label;
      button.addEventListener('click', () => {
        const selected = options.querySelector('input:checked');
        choice.close();
        choiceResolver?.({ action: action.value, targetId: selected ? Number(selected.value) : null });
        choiceResolver = null;
      });
      buttons.append(button);
    });
    choice.showModal();
    return new Promise(resolve => { choiceResolver = resolve; });
  }
  choice.addEventListener('cancel', () => { choiceResolver?.({ action: 'cancel' }); choiceResolver = null; });

  function previewPhotos() {
    const target = document.getElementById('revision-photo-preview');
    target.replaceChildren();
    form.elements.photo_urls.value.split('\n').map(url => url.trim()).filter(Boolean).slice(0, 30).forEach(url => {
      if (!/^(https?:\/\/|\/uploads\/)/.test(url)) return;
      const image = document.createElement('img'); image.src = url; image.alt = 'Фото товару';
      target.append(image);
    });
  }
  form.elements.photo_urls.addEventListener('input', previewPhotos);

  function addCrossOffer(offer = {}) {
    const row = document.createElement('div');
    row.className = 'revision-cross-row';
    const code = document.createElement('input');
    code.setAttribute('aria-label', 'Крос-номер');
    code.placeholder = 'Крос-номер';
    code.maxLength = 255;
    code.required = true;
    code.value = offer.code || '';
    const price = document.createElement('input');
    price.setAttribute('aria-label', 'Ціна крос-номера, USD');
    price.type = 'number';
    price.placeholder = 'USD';
    price.min = '0.01';
    price.max = '9999999999.99';
    price.step = '0.01';
    price.required = true;
    price.value = offer.price_usd || '';
    const remove = document.createElement('button');
    remove.type = 'button';
    remove.className = 'btn ghost small';
    remove.textContent = 'Прибрати';
    remove.addEventListener('click', () => row.remove());
    row.append(code, price, remove);
    crossRows.append(row);
    return code;
  }
  function showCrossOffers(adjusting = false) {
    crossFields.hidden = adjusting || !guaranteed.checked;
    crossFields.disabled = crossFields.hidden;
    const plain = document.getElementById('revision-plain-crosses');
    plain.hidden = adjusting || guaranteed.checked;
    if (!crossFields.hidden && !crossRows.children.length) {
      form.elements.cross_numbers.value.split(/[,;\n]+/).map(value => value.trim()).filter(Boolean)
        .forEach(code => addCrossOffer({ code }));
    }
  }
  guaranteed.addEventListener('change', () => showCrossOffers());
  document.getElementById('revision-add-cross').addEventListener('click', () => {
    if (crossRows.children.length < 100) addCrossOffer().focus();
  });

  function openEditor(data = {}, action = 'create', duplicateAction = '') {
    state = { action, target_id: action === 'create' ? null : data.id, version: data.version,
      request_id: requestId(), duplicate_action: duplicateAction };
    form.reset();
    textFields.forEach(field => { form.elements[field].value = data[field] ?? (field === 'producer_type' ? 'OEM' : field === 'price_usd' ? '0' : ''); });
    form.elements.part_number.value ||= input?.value.trim().toUpperCase() || '';
    form.elements.photo_urls.value = (data.photo_urls || []).join('\n');
    form.elements.qty.value = action === 'update' ? data.qty : 1;
    form.elements.qty.min = action === 'update' ? '0' : '1';
    const increment = action === 'increment';
    const decrement = action === 'decrement';
    const adjusting = increment || decrement;
    crossRows.replaceChildren();
    (data.cross_offers || []).forEach(addCrossOffer);
    guaranteed.checked = data.guaranteed || (guaranteedScope && action === 'create');
    guaranteed.disabled = adjusting || Boolean(data.guaranteed);
    form.elements.qty.max = decrement ? String(data.qty) : '2147483647';
    editor.dataset.mode = action;
    form.querySelectorAll('.revision-fields > label').forEach(label => { label.hidden = adjusting && !label.querySelector('[name="qty"], [name="location"]'); });
    form.querySelectorAll('input, textarea').forEach(element => { element.readOnly = adjusting && !['qty', 'location'].includes(element.name); });
    document.getElementById('revision-guaranteed-option').hidden = adjusting;
    showCrossOffers(adjusting);
    document.getElementById('revision-photo-files').disabled = adjusting;
    const actionLabel = decrement ? 'Відняти кількість' : 'Додати кількість';
    document.getElementById('revision-editor-title').textContent = adjusting ? actionLabel : action === 'update' ? 'Редагувати картку ревізії' : 'Нова картка ревізії';
    document.getElementById('revision-editor-help').textContent = adjusting
      ? `${data.part_number} · у ревізії ${data.qty} шт. Введіть, скільки ${decrement ? 'відняти' : 'додати'}.`
      : action === 'update' ? data.issues?.join(' ') || 'Вкажіть актуальну загальну кількість товару в цій картці.'
      : 'Вкажіть кількість, яку фактично знайшли. Картку буде збережено в окремій базі ревізії.';
    saveButton.textContent = adjusting ? actionLabel : 'Зберегти перевірений товар';
    saveStatus.textContent = ''; previewPhotos(); editor.showModal();
    document.getElementById('revision-photo-preview').hidden = adjusting;
    (adjusting || action === 'update' || data.name ? form.elements.qty : form.elements.name).focus();
  }

  async function useCard(item) {
    if (item.source === 'revision') {
      if (guaranteedScope && !item.guaranteed) {
        openEditor({ ...item, guaranteed: true }, 'update');
        return;
      }
      const answer = await ask('Товар уже є в ревізії', `${item.part_number} · ${item.name}. У картці вже ${item.qty} шт.`, [
        { value: 'increment', label: 'Додати кількість', primary: true },
        item.guaranteed ? { value: 'edit', label: 'Редагувати картку' } : { value: 'new', label: 'Створити нову картку' }
      ]);
      if (answer.action === 'increment') openEditor(item, 'increment');
      if (answer.action === 'edit') openEditor(item, 'update');
      if (answer.action === 'new') openEditor({ ...item, photo_urls: [] }, 'create', 'new_card');
    } else {
      const answer = await ask('Використати дані картки?', `${item.part_number} · ${item.name}. Фактичну кількість ви вкажете окремо.`, [
        { value: 'copy', label: 'Використати дані', primary: true }, { value: 'blank', label: 'Створити нову' }
      ]);
      if (answer.action === 'copy') openEditor(item);
      if (answer.action === 'blank') openEditor({ ...item, photo_urls: [] });
    }
  }

  function renderGroup(title, items) {
    if (!items.length) return;
    const heading = document.createElement('div'); heading.className = 'revision-result-heading'; heading.textContent = title; results.append(heading);
    items.forEach(item => {
      const button = document.createElement('button'); button.type = 'button'; button.className = 'revision-result';
      if (item.photo_urls.length) { const img = document.createElement('img'); img.src = item.photo_urls[0]; img.alt = ''; button.append(img); }
      const content = document.createElement('span'); content.className = 'revision-result-text';
      const code = document.createElement('strong'); code.textContent = item.part_number + ' · ' + item.name;
      const meta = document.createElement('small');
      meta.textContent = [item.brand, item.warehouse_name, item.location, item.source === 'revision' ? `${item.qty} шт. · Додав: ${item.created_by} · Перевірена наявність` : 'Усі товари'].filter(Boolean).join(' · ');
      content.append(code, meta); button.append(content);
      button.addEventListener('click', () => useCard(item)); results.append(button);
    });
  }

  async function search() {
    const query = input.value.trim();
    if (query.length < 3) return;
    controller = new AbortController();
    searchStatus.textContent = 'Шукаємо картки…';
    try {
      const params = new URLSearchParams({ q: query, scope: root.dataset.scope || '' });
      const response = await fetch(root.dataset.searchUrl + '?' + params, { signal: controller.signal });
      if (response.redirected) throw new Error('Увійдіть у кабінет та оновіть сторінку.');
      if (!response.ok) throw new Error('Не вдалося виконати пошук. Спробуйте ще раз.');
      const data = await response.json();
      if (input.value.trim() !== query) return;
      results.replaceChildren();
      renderGroup('Уже перевірені товари — база ревізії', data.revision);
      renderGroup('Усі товари', data.catalog);
      results.hidden = !data.revision.length && !data.catalog.length;
      searchStatus.textContent = results.hidden ? 'Збігів немає. Натисніть «Створити картку», щоб додати товар вручну.' : 'Оберіть картку або створіть нову. Основна база використовується для підказок.';
    } catch (err) { if (err.name !== 'AbortError') searchStatus.textContent = err.message; }
  }
  input?.addEventListener('input', () => {
    clearTimeout(searchTimer); controller?.abort(); results.hidden = true;
    if (input.value.trim().length < 3) { searchStatus.textContent = 'Введіть щонайменше 3 символи для пошуку.'; return; }
    searchTimer = setTimeout(search, 250);
  });
  input?.addEventListener('keydown', event => {
    if (event.key === 'ArrowDown') { const first = results.querySelector('button'); if (!results.hidden && first) { event.preventDefault(); first.focus(); } }
    if (event.key === 'Escape') results.hidden = true;
  });
  document.getElementById('revision-search-form')?.addEventListener('submit', event => {
    event.preventDefault(); openEditor({ part_number: input.value.trim().toUpperCase() });
  });
  root.querySelectorAll('[data-revision-add]').forEach(button => button.addEventListener('click', () => openEditor(pageCards[button.dataset.revisionAdd], 'increment')));
  root.querySelectorAll('[data-revision-edit]').forEach(button => button.addEventListener('click', () => openEditor(pageCards[button.dataset.revisionEdit], 'update')));
  root.querySelectorAll('[data-revision-subtract]').forEach(button => button.addEventListener('click', () => openEditor(pageCards[button.dataset.revisionSubtract], 'decrement')));
  root.querySelectorAll('[data-revision-create]').forEach(button => button.addEventListener('click', () => openEditor(pageCards[button.dataset.revisionCreate])));
  root.querySelectorAll('.revision-print-form').forEach(printForm => printForm.addEventListener('submit', event => {
    const defaultQty = Math.min(Math.max(Number(printForm.dataset.defaultQty) || 1, 1), 1000);
    const answer = window.prompt('Кількість етикеток для друку (від 1 до 1000):', String(defaultQty));
    if (answer === null) { event.preventDefault(); return; }
    const value = answer.trim();
    if (!/^[0-9]{1,4}$/.test(value) || Number(value) < 1 || Number(value) > 1000) {
      event.preventDefault();
      window.alert('Вкажіть цілу кількість етикеток від 1 до 1000.');
      return;
    }
    printForm.elements.label_qty.value = String(Number(value));
  }));
  document.querySelectorAll('[data-close-editor]').forEach(button => button.addEventListener('click', () => { if (!busy) editor.close(); }));
  editor.addEventListener('cancel', event => { if (busy) event.preventDefault(); });

  document.getElementById('revision-photo-files').addEventListener('change', async event => {
    if (busy || !event.target.files.length) return;
    busy = true; saveButton.disabled = true; saveStatus.textContent = 'Завантажуємо фото…';
    try {
      const body = new FormData();
      Array.from(event.target.files).forEach(file => body.append('photos', file));
      const response = await fetch(root.dataset.uploadUrl, { method: 'POST', headers: { 'X-Revision-Token': root.dataset.token }, body });
      if (response.redirected) throw new Error('Увійдіть у кабінет та оновіть сторінку.');
      const data = await response.json();
      if (!response.ok || !data.ok) throw new Error(data.error || 'Не вдалося завантажити фото.');
      form.elements.photo_urls.value = [form.elements.photo_urls.value, ...data.urls].filter(Boolean).join('\n');
      previewPhotos(); saveStatus.textContent = 'Фото додано. Збережіть картку.';
    } catch (err) { saveStatus.textContent = err.message; }
    finally { busy = false; saveButton.disabled = false; event.target.value = ''; }
  });

  form.addEventListener('submit', async event => {
    event.preventDefault();
    if (busy) return;
    busy = true; saveButton.disabled = true; saveStatus.textContent = 'Зберігаємо…';
    const payload = { ...state, qty: form.elements.qty.value,
      photo_urls: form.elements.photo_urls.value.split('\n').map(value => value.trim()).filter(Boolean) };
    textFields.forEach(field => { payload[field] = form.elements[field].value; });
    if (guaranteed.checked && !crossFields.disabled) {
      payload.guaranteed = true;
      payload.cross_numbers = '';
      payload.cross_offers = Array.from(crossRows.children, row => {
        const [code, price] = row.querySelectorAll('input');
        return { code: code.value.trim(), price_usd: price.value };
      });
    }
    try {
      for (;;) {
        const response = await fetch(root.dataset.saveUrl, { method: 'POST', headers: {
          'Content-Type': 'application/json', 'X-Revision-Token': root.dataset.token
        }, body: JSON.stringify(payload) });
        if (response.redirected) throw new Error('Увійдіть у кабінет та оновіть сторінку.');
        const data = await response.json();
        if (response.status === 409 && data.code === 'duplicate') {
          const updating = payload.action === 'update';
          const actions = updating ? [{ value: 'new', label: 'Зберегти з цим номером', primary: true }] : [
            { value: 'increment', label: 'Додати кількість', primary: true }, { value: 'new', label: 'Створити нову картку' }
          ];
          const answer = await ask('Товар уже є в ревізії', updating
            ? 'Цей номер уже має інша картка. Зберегти змінений номер окремо?'
            : 'Виберіть картку, до якої додати введену кількість, або створіть окрему картку.', actions, data.duplicates);
          if (answer.action === 'cancel') { saveStatus.textContent = 'Збереження скасовано. Дані форми збережені.'; return; }
          if (answer.action === 'increment') { payload.action = 'increment'; payload.target_id = answer.targetId; }
          else payload.duplicate_action = 'new_card';
          continue;
        }
        if (!response.ok || !data.ok) throw new Error(data.error || 'Не вдалося зберегти товар.');
        saveStatus.textContent = 'Збережено. Перевірена наявність.';
        const destination = new URL(window.location.href);
        if (root.dataset.products && (payload.action === 'create' || (payload.action === 'update' && data.card.guaranteed))) {
          if (payload.action === 'create') {
            destination.searchParams.set('warehouse_id', 'all');
          } else if (data.warehouse_id && destination.searchParams.get('warehouse_id') !== 'all') {
            destination.searchParams.set('warehouse_id', data.warehouse_id);
          }
          destination.searchParams.set('q', data.card.part_number);
          destination.searchParams.set('edit', data.card.part_number);
          destination.searchParams.set('locate', '0');
          destination.searchParams.delete('page');
        } else if (!root.dataset.products) {
          destination.searchParams.delete('edit');
          if (data.card.guaranteed) destination.searchParams.set('tab', 'guaranteed');
        }
        window.location.assign(destination.pathname + destination.search);
        return;
      }
    } catch (err) { saveStatus.textContent = err.message || 'Не вдалося зберегти товар. Спробуйте ще раз.'; }
    finally { busy = false; saveButton.disabled = false; }
  });
  const requestedCard = Object.values(pageCards).find(item => String(item.id) === root.dataset.editId);
  if (requestedCard) openEditor(requestedCard, 'update');
})();
