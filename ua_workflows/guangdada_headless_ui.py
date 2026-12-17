"""Visible UI preparation shared by the independent browser collector."""
import hashlib
import json
import re
import time

PRESETS = (
    {'key': 'game', 'category': '游戏', 'group': r'^(?:预设)?快捷操作\s*[⌃⌄↑↓^]*$', 'preset': 'afizzy竞品游戏'},
    {'key': 'tool', 'category': '工具', 'group': r'^(?:afizzy\s*)?快捷操作\s*[⌃⌄↑↓^]*$', 'preset': 'afizzy竞品'},
)
WEEKLY_PRESET = {**PRESETS[1], "key": "weekly_tool", "preset": "afizzy周采集工具"}
DAILY_PRESETS = (
    *PRESETS,
    *(
        {**PRESETS[1], 'key': f'tool{number}', 'preset': f'afizzy竞品{number}'}
        for number in (2, 3, 4)
    ),
)

AVAILABLE_PRESETS = (*DAILY_PRESETS, WEEKLY_PRESET)


def selected_presets(keys=None):
    keys=list(keys or [p['key'] for p in PRESETS])
    if not keys or len(keys)!=len(set(keys)) or not set(keys)<={p['key'] for p in AVAILABLE_PRESETS}:
        raise ValueError('Unknown or duplicate preset range')
    if WEEKLY_PRESET['key'] in keys and keys != [WEEKLY_PRESET['key']]:
        raise ValueError('周采集只能使用唯一独立预设')
    return [dict(p) for p in AVAILABLE_PRESETS if p['key'] in keys]


def preset_scope_suffix(scope):
    keys=[p['key'] for p in scope]
    return 'both' if keys==['game','tool'] else '_'.join(keys)

class PreparationError(RuntimeError):
    pass


def unique_visible(locator, description, optional=False):
    found=[x for x in locator.all() if x.is_visible()]
    if len(found)>1:
        # Responsive layout measurements can have nonzero rects while clipped
        # outside the toolbar. Prefer a unique actual on-screen hit target;
        # never click a hidden measuring copy or choose between two real ones.
        hit=[x for x in found if x.evaluate('''e=>{
          const r=e.getBoundingClientRect(),l=Math.max(0,r.left),t=Math.max(0,r.top),right=Math.min(innerWidth,r.right),bottom=Math.min(innerHeight,r.bottom);
          if(right<=l || bottom<=t)return false;
          const target=document.elementFromPoint((l+right)/2,(t+bottom)/2);
          return !!target && (target===e || e.contains(target));
        }''')]
        if len(hit)==1:return hit[0]
    if len(found)==1:
        return found[0]
    if not found and optional:
        return None
    raise PreparationError(f'{description}可见匹配数为{len(found)}，未猜测点击位置')


def exact(page, text):
    return page.get_by_text(re.compile(r'^\s*'+re.escape(text)+r'\s*$', re.I))


def selected(locator):
    return locator.evaluate('''e=>{
      const label=e.textContent.replace(/\\s/g,'');
      for(let p=e,n=0;p && n<5 && p.textContent.replace(/\\s/g,'')===label;p=p.parentElement,n++){
        for(const a of ['aria-selected','aria-pressed','aria-checked'])if(p.getAttribute(a)==='true')return true;
        if(p.classList.contains('text-primary') && p.classList.contains('border-primary'))return true;
        if([...p.classList].some(c=>/^(active|selected|ant-tabs-tab-active|text-blue-(500|600|700))$/.test(c)))return true;
      }return false;
    }''')


def ordered_preset_context(context):
    return {**context, **{
        name: sorted(context[name], key=lambda value: json.dumps(value, sort_keys=True, ensure_ascii=False))
        for name in ('inputs', 'selected')}}


def preset_filter_digest(context, dates, *, order_invariant=False):
    """Hash the visible filters, excluding the approved date controls."""
    values = {date for date in dates if date}
    values |= {date.replace('-', '/') for date in values}
    date_label = re.compile(r'^(?:time_range|开始日期|结束日期|start date|end date)$', re.I)
    shortcut = re.compile(r'^(?:7天|30天|90天|365天|近[一1]年|一年|自定义)$')
    inputs = [item for item in context['inputs'] if not date_label.fullmatch(item['label'])]
    selected = [item for item in context['selected']
                if not date_label.fullmatch(item.get('label', '')) and not shortcut.fullmatch(item['text'])]
    def mask(item):
        for value in values:
            item = item.replace(value, '<date>')
        return item
    frozen = {**context, 'inputs': inputs, 'selected': selected,
              'query': [[key, mask(value) if re.search(r'date|time', key, re.I) else value]
                        for key, value in context['query']]}
    if order_invariant:
        frozen = ordered_preset_context(frozen)
    return hashlib.sha256(json.dumps(frozen, sort_keys=True, ensure_ascii=False).encode()).hexdigest()


def verified_sort(scan, mode):
    if mode == 'estimate-full':
        sort = scan.get('sortState') or {}
        return sort.get('status') == 'other-sort' and sort.get('selectedLabel') == '展示估值'
    return mode == 'newest' and scan.get('newestFirst') is True


class PresetUI:
    def __init__(self, page, bridge, tab_id, selectors=None, timeout=30):
        self.page,self.bridge,self.tab_id=page,bridge,tab_id
        self.selectors=selectors or {}
        self.timeout=timeout

    def safe(self):
        access=self.bridge.call('access',self.tab_id)
        if access.get('blocked'):
            raise PreparationError(access.get('reason','需要人工登录或验证'))

    def wait(self, observe, description):
        end=time.monotonic()+self.timeout
        while time.monotonic()<end:
            self.safe()
            value=observe()
            if value:
                return value
            self.page.wait_for_timeout(200)
        raise PreparationError(description+'等待超时，未启动下载任务')

    def category(self, name):
        selector=self.selectors.get('category_'+('game' if name=='游戏' else 'tool'))
        def find():
            if selector:return unique_visible(self.page.locator(selector),'分类'+name,True)
            node=unique_visible(self.page.get_by_role('tab',name=name,exact=True),'分类'+name,True)
            return node or unique_visible(exact(self.page,name),'分类'+name,True)
        node=self.wait(find,'分类'+name+'加载')
        if not selected(node):
            self.safe();node.click()
        self.wait(lambda:selected(node),'分类'+name+'选中状态')
        return node

    def date_inputs(self):
        selector=self.selectors.get('date_range','.ant-picker-range')
        root=unique_visible(self.page.locator(selector),'网站日期范围')
        inputs=[x for x in root.locator('input').all() if x.is_visible()]
        if len(inputs)!=2:
            raise PreparationError('日期范围没有唯一的开始/结束输入框，请配置date_range选择器')
        return inputs

    def read_dates(self):
        return [x.input_value().strip().replace('/','-') for x in self.date_inputs()]

    def pick_calendar(self, value):
        year,month,_=map(int,value.split('-'))
        for _ in range(241):
            dropdown=unique_visible(self.page.locator('.ant-picker-dropdown'),'日期面板')
            cell=unique_visible(dropdown.locator(f'.ant-picker-cell-in-view[title="{value}"]:not(.ant-picker-cell-disabled)'),value,True)
            if cell:
                self.safe();cell.click();return
            panels=[x for x in dropdown.locator('.ant-picker-panel').all() if x.is_visible()]
            if not panels:raise PreparationError('无法识别日期日历面板')
            view=panels[0].locator('.ant-picker-header-view').inner_text()
            numbers=re.findall(r'\d+',view)
            if len(numbers)!=2 or len(numbers[0])!=4:
                raise PreparationError('无法核对日历年月：'+view)
            current=int(numbers[0])*12+int(numbers[1]);target=year*12+month
            if current==target:raise PreparationError('目标日期在当前月不可选择')
            panel=panels[0] if target<current else panels[-1]
            button=unique_visible(panel.locator('.ant-picker-header-prev-btn' if target<current else '.ant-picker-header-next-btn'),'日历翻月')
            self.safe();button.click()
        raise PreparationError('日历翻月超过240次预算')

    def set_date(self, value):
        # Always execute AFTER the preset; a preset can replace date state.
        def ready():
            root=unique_visible(self.page.locator(self.selectors.get('date_range','.ant-picker-range')),'网站日期范围',True)
            return root and len([n for n in root.locator('input').all() if n.is_visible()])==2
        self.wait(ready,'预设后的日期控件加载')
        for index in (0,1):
            field=self.date_inputs()[index]
            self.safe()
            if field.get_attribute('readonly') is not None:
                field.click();self.pick_calendar(value)
            else:
                field.fill(value)
                field.press('Tab' if index==0 else 'Enter')
        confirm=unique_visible(self.page.locator('.ant-picker-dropdown').get_by_role('button',name=re.compile(r'^(确定|确 定|OK)$')),'日期确定',True)
        if confirm:self.safe();confirm.click()
        self.wait(lambda:self.read_dates()==[value,value],'指定日期读回')

    def apply_preset(self, preset):
        self.safe()
        self.category(preset['category'])
        before=self.bridge.call('context',self.tab_id)
        weekly = preset == WEEKLY_PRESET
        label = (lambda root: root.get_by_text(preset['preset'], exact=True)) if weekly else (lambda root: exact(root, preset['preset']))
        def exact_weekly(locator):
            nodes = [node for node in locator.all() if node.is_visible()]
            if len(nodes) > 1:
                raise PreparationError('周预设在同一快捷入口有多个同名可见条目')
            return nodes[0] if nodes else None

        def find_item(root, description):
            if weekly:
                return exact_weekly(label(root))
            return unique_visible(label(root), description, True)
        if weekly:
            item = find_item(self.page, '快捷预设')
        else:
            try:item = find_item(self.page, '快捷预设')
            except PreparationError:item=None
        if item is None:
            group_selector=self.selectors.get('group_'+preset['key'])
            group=unique_visible(self.page.locator(group_selector) if group_selector else self.page.get_by_text(re.compile(preset['group'],re.I)),'快捷操作分组')
            self.safe();group.click()
            def menu_item():
                menus=self.page.locator('[role="menu"],.ant-dropdown-menu')
                if weekly:
                    # The site mirrors menu items as shortcut chips. Only an
                    # item inside the opened menu represents the saved entry.
                    return exact_weekly(self.page.locator('[role="menuitem"]').get_by_text(preset['preset'], exact=True))
                try:
                    scoped=find_item(menus,'菜单内对应快捷预设')
                    if scoped:return scoped
                    if any(m.is_visible() for m in menus.all()):return None
                    return find_item(self.page,'快捷预设')
                except PreparationError:return None
            item=self.wait(menu_item,'对应快捷预设菜单出现')
        self.safe();item.click()
        # Observe an applied preset, not merely a successful click return.
        after=self.wait(lambda: self._preset_changed(before,item, check_selected=not weekly),'预设生效')
        return after

    def inspect_weekly(self, evidence):
        self.page.screenshot(path=str(evidence / 'before.png'), full_page=True)
        observation = self.apply_preset(WEEKLY_PRESET)
        dates = self.read_dates()
        context = self.bridge.call('context', self.tab_id)
        scan = self.bridge.call('scan', self.tab_id)
        self.page.screenshot(path=str(evidence / 'observed.png'), full_page=True)
        return {'preset': WEEKLY_PRESET['preset'], 'category': WEEKLY_PRESET['category'],
                'dates': dates, 'newestFirst': scan.get('newestFirst') is True,
                'sort_state': scan.get('sortState'),
                'preset_filter_sha256': preset_filter_digest(context, dates),
                'preset_observation': observation, 'visible_filters': context}

    def prepare(self, preset, value, evidence, *, approved_filter_sha256=None, sort_mode='newest', use_preset_dates=False, filter_order_invariant=False):
        self.page.screenshot(path=str(evidence / 'before.png'), full_page=True)
        after = self.apply_preset(preset)
        weekly = preset == WEEKLY_PRESET
        preset_filter = None
        preset_date_evidence = None
        if weekly:
            if use_preset_dates:
                def observe_approved_preset():
                    dates = self.read_preset_dates()
                    if dates != {'range_option': '30', 'custom_dates': ['', '']}:
                        return None
                    context = self.bridge.call('context', self.tab_id)
                    fingerprint = preset_filter_digest(context, dates['custom_dates'],
                                                       order_invariant=filter_order_invariant)
                    return (dates, fingerprint) if fingerprint == approved_filter_sha256 else None
                preset_date_evidence, preset_filter = self.wait(observe_approved_preset, '周预设原生 30 天及已批准筛选读回')
            else:
                context = self.bridge.call('context', self.tab_id)
                preset_filter = preset_filter_digest(context, self.read_dates(), order_invariant=filter_order_invariant)
            if approved_filter_sha256 != preset_filter:
                raise PreparationError('周预设实际筛选快照未获批准或已变化')
            if sort_mode == 'estimate-full':
                self.wait(lambda: verified_sort(self.bridge.call('scan', self.tab_id), sort_mode),
                          '已保存周预设排序读回')
        if not use_preset_dates:
            self.set_date(value)
        expected_dates = preset_date_evidence['custom_dates'] if use_preset_dates else [value,value]
        if weekly:
            def read_sort():
                return self.bridge.call('scan', self.tab_id)
            if sort_mode == 'estimate-full' and not use_preset_dates and not verified_sort(read_sort(), sort_mode):
                # The custom date picker resets the toolbar ordering. Restore
                # the approved preset ordering without editing the saved preset.
                toolbar = self.page.locator('.cursor-pointer.whitespace-nowrap')
                estimate = unique_visible(toolbar.get_by_text('展示估值', exact=True), '展示估值排序')
                self.safe()
                estimate.click()
            self.wait(lambda: verified_sort(read_sort(), sort_mode), '周预设排序读回')
        else:
            newest=unique_visible(exact(self.page,'最新创意'),'最新创意排序')
            self.safe();newest.click()
        fingerprint=None;stable_since=0
        def stable_scan():
            nonlocal fingerprint,stable_since
            if self.read_dates()!=expected_dates or any(n.is_visible() for n in self.page.locator('.ant-spin-spinning,.ant-skeleton,[aria-busy="true"]').all()):
                fingerprint=None;stable_since=0;return None
            try:
                scan=self.bridge.call('scan',self.tab_id)
            except Exception:
                return None
            marker = None
            if weekly and scan.get('cardKeys') == []:
                messages = self.page.get_by_text(re.compile(r'^(暂无数据|暂无创意|No data)$')).all()
                markers = {node.inner_text().strip() for node in messages if node.is_visible()}
                pagination = self.page.locator('.ant-pagination').all()
                last = (not any(node.is_visible() for node in pagination)
                        or not self.bridge.call('pagination', self.tab_id).get('hasNext'))
                if len(markers) == 1 and last:
                    marker = markers.pop()
            if not (verified_sort(scan, sort_mode) and (marker or scan.get('cardKeys') and all(scan['cardKeys']))):
                fingerprint=None;stable_since=0;return None
            key=(scan['pageNumber'],tuple(scan['cardKeys']),marker)
            if key!=fingerprint:fingerprint=key;stable_since=time.monotonic();return None
            return {**scan, 'empty_marker': marker} if time.monotonic()-stable_since>=2 else None
        second=self.wait(stable_scan,'列表及最新创意排序稳定')
        self.category(preset['category'])
        if self.read_dates()!=expected_dates or use_preset_dates and self.read_preset_dates()!=preset_date_evidence:
            raise PreparationError('启动前日期发生变化')
        self.page.screenshot(path=str(evidence/'prepared.png'),full_page=True)
        if weekly:
            actual_filter = preset_filter_digest(self.bridge.call('context', self.tab_id), expected_dates,
                                                 order_invariant=filter_order_invariant)
            if actual_filter != preset_filter:
                raise PreparationError('页首稳定后，周预设筛选条件变化')
        proof = {'category':preset['category'],'preset':preset['preset'],'date_start':expected_dates[0],'date_end':expected_dates[1],'newestFirst':second.get('newestFirst') is True,'pageNumber':second['pageNumber'],'cardKeys':second['cardKeys'],'preset_observation':after}
        if weekly:
            proof.update(filter_sha256=preset_filter, verified_empty=bool(second['empty_marker']),
                         empty_marker=second['empty_marker'], sort_mode=sort_mode, sort_state=second.get('sortState'))
            if use_preset_dates:
                proof['preset_dates'] = preset_date_evidence
        return proof

    def read_preset_dates(self):
        context = self.bridge.call('context', self.tab_id)
        selected = [v['value'] for v in context['inputs'] if v.get('label') == 'time_range' and v.get('checked') is True]
        return {'range_option': selected[0] if len(selected)==1 else None, 'custom_dates': self.read_dates()}

    def _preset_changed(self,before,item, *, check_selected=True):
        after=self.bridge.call('context',self.tab_id)
        if after!=before:return 'visible-filter-context-changed'
        if check_selected and item.is_visible() and selected(item):return 'preset-control-selected'
        return None
