$(document).ready(function () {
    _listVehicles.init();
    if (typeof _multiWeight !== 'undefined') {
        _multiWeight.bindEvents();
    }
    if (typeof _obdToken !== 'undefined') {
        _obdToken.bindEvents();
        _obdToken.onChanged = function () {
            _listVehicles.ListCartoFactory();
            _listVehicles.ListCartoFactory_Da_SL();
        };
        _obdToken.onImported = function () {
            _listVehicles.ListCartoFactory();
            _listVehicles.ListCartoFactory_Da_SL();
        };
    }
    // 1 bộ filter dùng chung cho cả Chưa xử lý + Đã xử lý
    var input_shared = document.getElementById("input_list_vehicles_filter");
    if (input_shared) {
        input_shared.addEventListener("keyup", function () {
            _listVehicles.ApplySharedFilter();
        });
        input_shared.addEventListener("keypress", function (event) {
            if (event.key === "Enter") {
                event.preventDefault();
                _listVehicles.ApplySharedFilter();
            }
        });
    }
    $(document).on('change', '#goods_filter_shared', function () {
        _listVehicles.ApplySharedFilter();
    });

    // Bug 46: sửa Net cân vào (chờ + đã xử lý)
    $(document).on('blur', '#data_chua_xu_ly input.VehicleWeightIn, #data_da_xu_ly input.VehicleWeightIn, .list-vehicles-table input.VehicleWeightIn', function () {
        var element = $(this);
        var originalValue = element.attr('data-original') || "";
        var currentValue = element.val();
        if (currentValue === originalValue) return;
        var id = element.attr('data-id');
        var weight_In = currentValue != undefined && currentValue !== ""
            ? String(currentValue).replace(/[^\d]/g, '')
            : 0;
        _listVehicles.UpdateVehicleWeightIn(id, weight_In, element);
    });

    // Chờ xử lý: >5 dòng → nút cạnh title; mặc định thu còn 5 dòng
    $(document).on('click', '.js-lv-pending-toggle', function () {
        var $btn = $(this);
        var $section = $('#lv_pending_section');
        var collapsed = $section.toggleClass('is-wi-rows-collapsed').hasClass('is-wi-rows-collapsed');
        $btn.attr('aria-expanded', collapsed ? 'false' : 'true');
        _listVehicles.MarkPendingOverflowRows();
        _listVehicles.SyncPendingToggleLabel();
    });

    // Đã xử lý: nút cạnh label — mặc định collapse hết; Xem thêm → expand hết
    $(document).on('click', '.js-lv-processed-toggle', function () {
        var $btn = $(this);
        var $section = $('#lv_processed_section');
        var collapsed = $section.toggleClass('is-processed-collapsed').hasClass('is-processed-collapsed');
        $btn.attr('aria-expanded', collapsed ? 'false' : 'true');
        _listVehicles.SyncProcessedToggleLabel();
    });

    let $menu = null;
    let $currentBtn = null;
    let $colHelpTip = null;

    function closeColHelpTip() {
        if ($colHelpTip) {
            $colHelpTip.remove();
            $colHelpTip = null;
        }
    }

    function decodeTipEntities(s) {
        if (!s) return '';
        // An toàn nếu tip còn entity cũ (&#226; / &gt;) từ lần encode trước
        var el = document.createElement('textarea');
        el.innerHTML = s;
        return el.value;
    }

    $(document).on('mouseenter focus', '.list-vehicles-table .col-help', function () {
        closeColHelpTip();
        var text = decodeTipEntities($(this).attr('data-tip'));
        if (!text) return;
        $colHelpTip = $('<div class="col-help-tip"></div>').text(text).appendTo('body');
        var r = this.getBoundingClientRect();
        var top = r.bottom + 6 + window.scrollY;
        var left = r.left + window.scrollX - 8;
        var tipW = $colHelpTip.outerWidth();
        var maxLeft = window.scrollX + $(window).width() - tipW - 8;
        if (left > maxLeft) left = Math.max(8, maxLeft);
        if (left < 8) left = 8;
        $colHelpTip.css({ top: top, left: left });
    }).on('mouseleave blur', '.list-vehicles-table .col-help', closeColHelpTip);

    $(window).on('resize.colhelp', closeColHelpTip);
    document.addEventListener('scroll', closeColHelpTip, true);

    // 🕵️ Lắng nghe sự kiện toàn cục để đóng menu khi cần
    $(window).on('resize.dropdown', function () {
        if ($menu) closeMenu();
    });

    $(document).on('click', '.status-dropdown .dropdown-toggle', function (e) {
        e.stopPropagation();
        const $btn = $(this);
        if ($btn.hasClass("disabled") || $btn.is(":disabled")) return;

        const optsData = $btn.data('options');
        const options = Array.isArray(optsData) ? optsData : JSON.parse(optsData);
        const currentText = $.trim($btn.text());

        if ($menu) closeMenu();
        $currentBtn = $btn;

        $menu = $('<div class="dropdown-menu"><ul></ul></div>');
        const $ul = $menu.find('ul');

        options.forEach(opt => {
            $('<li>')
                .text(opt.text)
                .addClass('status-option')
                .attr('data-value', opt.value)
                .toggleClass('active', opt.text === currentText)
                .appendTo($ul);
        });

        // --- 🔧 Tính toán vị trí Absolute Portal ---
        $menu.css({
            position: 'absolute',
            display: 'block',
            visibility: 'hidden',
            zIndex: 999999
        }).appendTo('body');

        const offset = $btn.offset();
        const btnHeight = $btn.outerHeight();
        const menuHeight = $menu.outerHeight() || 250;
        const menuWidth = $menu.outerWidth();
        const winHeight = $(window).height();
        const scrollByWindow = $(window).scrollTop();
        const winWidth = $(window).width();
        const paddingScreen = 20;

        let cssTop = offset.top + btnHeight;
        let cssLeft = offset.left;

        if (offset.left + menuWidth + paddingScreen > winWidth) {
            cssLeft = offset.left + $btn.outerWidth() - menuWidth;
        }

        // Tọa độ tương đối so với viewport để tính Drop-up
        const rectTop = offset.top - scrollByWindow;
        const spaceBelow = winHeight - (rectTop + btnHeight);
        const spaceAbove = rectTop;

        if (spaceBelow < menuHeight + paddingScreen && spaceAbove > spaceBelow) {
            cssTop = offset.top - menuHeight;
            $menu.addClass('drop-up');
        } else {
            $menu.removeClass('drop-up');
        }

        $menu.css({
            top: cssTop,
            left: cssLeft,
            visibility: 'visible'
        });

        // 🕵️ Lắng nghe cuộn từ tất cả các thẻ cha để đóng menu ngay khi cuộn
        $btn.parents().on('scroll.dropdown', function () {
            closeMenu();
        });
        $(window).on('scroll.dropdown', function () {
            closeMenu();
        });
    });

    $(document).on('click', '.dropdown-menu li', function (e) {
        e.stopPropagation();
        $(this).closest('ul').find('li').removeClass('active');
        $(this).addClass('active');
        if ($menu && $currentBtn) {
            const $active = $(this);
            const text = $active.text();
            const val_TT = $active.attr('data-value');
            const $row = $currentBtn.closest('tr');
            let id_row = 0;
            if ($row.length) {
                const classAttr = $row.attr('class');
                const match = classAttr.match(/CartoFactory_(\d+)/);
                if (match && match[1]) {
                    id_row = match[1];
                }
            }

            var weight = $('.CartoFactory_' + id_row + '_weight').val();
            var note = "";

            const cls = $active.attr('class').split(/\s+/)
                .filter(c => c !== 'active')[0] || '';

            $currentBtn
                .text(text)
                .removeClass(function (_, old) {
                    return (old.match(/(^|\s)status-\S+/g) || []).join(' ');
                })
                .addClass(cls);

            if (($currentBtn.attr('data-field') || '') === 'diff-classify') {
                _listVehicles.UpdateDiffClassify(id_row, val_TT);
            } else {
                _listVehicles.UpdateStatus(id_row, val_TT, 7, weight, note);
                if (val_TT == 0) {
                    $('#dataBody-0').find('.CartoFactory_' + id_row).remove();
                } else {
                    $('#dataBody-1').find('.CartoFactory_' + id_row).remove();
                    $('#dataBody-0').find('.CartoFactory_' + id_row).remove();
                }
            }
        }
        closeMenu();
    });

    // Đóng menu khi click ra ngoài
    $(document).on('click', function () {
        closeMenu();
    });

    function closeMenu() {
        if ($menu) {
            $menu.remove();
            $menu = null;
            if ($currentBtn) $currentBtn.parents().off('scroll.dropdown');
            $(window).off('scroll.dropdown');
            $currentBtn = null;
        }
    }
    const connection = new signalR.HubConnectionBuilder()
        .withUrl("/CarHub", { transport: signalR.HttpTransportType.WebSockets, skipNegotiation: true })
        .withAutomaticReconnect([2000, 5000, 10000])
        .build();
    connection.start()
        .then(() => console.log("✅ SignalR connected"))
        .catch(err => console.error(err));
    if (typeof _inspectionRealtime !== 'undefined') _inspectionRealtime.bind(connection);

    const TroughOptions = [
        { text: "Máng 1", value: "1" },
        { text: "Máng 2", value: "2" },
        { text: "Máng 3", value: "3" },
        { text: "Máng 4", value: "4" },
        { text: "Máng 5", value: "5" },
        { text: "Máng 6", value: "6" },
        { text: "Máng 7", value: "7" },
        { text: "Máng 8", value: "8" }
    ];
    const StatusOptions = [
        { text: "Blank", value: "2" },
        { text: "Đã cân ra", value: "0" }
    ];
    const DiffClassifyOptions = [
        { text: "Dư hàng", value: "1" },
        { text: "Xe chất dồn đầu", value: "2" },
        { text: "Yếu/Dư bì", value: "3" },
        { text: "Dư/Thiếu hàng", value: "4" },
        { text: "Lí do khác", value: "5" }
    ];

    const jsonTrough = JSON.stringify(TroughOptions);
    const jsonStatus = JSON.stringify(StatusOptions);
    const jsonDiffClassify = JSON.stringify(DiffClassifyOptions);

    function allowedDiffKg(net) {
        // #15: >20000→40; >10000→30; >0→20
        if (net > 20000) return 40;
        if (net > 10000) return 30;
        if (net > 0) return 20;
        return null;
    }

    var obdIconSvg = '<span class="car-call-obd__icon" aria-hidden="true"><svg viewBox="0 0 16 16" fill="none" xmlns="http://www.w3.org/2000/svg"><rect x="2.5" y="2" width="11" height="12" rx="1.5" stroke="#22c55e" stroke-width="1.4"/><path d="M5 5.5h6M5 8h6M5 10.5h4" stroke="#22c55e" stroke-width="1.3" stroke-linecap="round"/></svg></span>';

    function formatObdCell(item) {
        if (typeof _obdToken !== 'undefined') {
            return _obdToken.formatTd(item, 'col-auto-obd obd-col');
        }
        return '<td class="col-auto-obd obd-col"></td>';
    }

    function firstShipTo(item) {
        // Ship-to Party Name từ OBD đại diện (fallback mã)
        var list = item.obdList || item.ObdList || [];
        for (var i = 0; i < list.length; i++) {
            var name = (list[i].shipToPartyName || list[i].ShipToPartyName || '').trim();
            if (name) return name;
        }
        for (var j = 0; j < list.length; j++) {
            var code = (list[j].shipToParty || list[j].ShipToParty || '').trim();
            if (code) return code;
        }
        return item.firstObdShipToName || item.FirstObdShipToName || item.firstObdShipTo || item.FirstObdShipTo || '';
    }

    function formatDateTime(val) {
        if (!val) return '';
        var date = new Date(val);
        if (isNaN(date.getTime())) return '';
        if (typeof cmsFmtDateTime === 'function') return cmsFmtDateTime(date);
        return String(date.getHours()).padStart(2, '0') + ':' +
            String(date.getMinutes()).padStart(2, '0') + ' ' +
            String(date.getDate()).padStart(2, '0') + '/' +
            String(date.getMonth() + 1).padStart(2, '0') + '/' +
            date.getFullYear();
    }

    // Hàm render row — layout wireframe (1 xe / 1 dòng)
    function renderRow(item, isProcessed) {
        var formatted = formatDateTime(item.vehicleWeighingTimeComplete);
        var formatted2 = formatDateTime(item.vehicleTroughTimeComeOut);
        var weightIn = Number(item.vehicleWeightIn) || 0;
        var weightOut = Number(item.vehicleWeightOut) || 0;
        var weightInVal = weightIn > 0 ? Math.round(weightIn).toLocaleString('en-US') : '';
        var weightOutVal = weightOut > 0 ? weightOut.toLocaleString('en-US') : '';
        // Bug 46: Net cân vào editable (chờ + đã XL)
        var weightInInput =
            `<input type="text" class="input-form VehicleWeightIn currency" maxlength="8"
                value="${weightInVal}" data-original="${weightInVal}" data-id="${item.id}"
                oninput="this.value = this.value.replace(/[^0-9]/g, '').slice(0, 8);" />`;
        var obdList = item.obdList || item.ObdList || [];
        var obdTotal = 0;
        var obdTotalWeight = 0;
        var hasTotalWeight = false;
        for (var oi = 0; oi < obdList.length; oi++) {
            obdTotal += Number(obdList[oi].netWeight != null ? obdList[oi].netWeight : obdList[oi].NetWeight) || 0;
            var tw = obdList[oi].totalWeight != null ? obdList[oi].totalWeight : obdList[oi].TotalWeight;
            if (tw != null && tw !== '') {
                hasTotalWeight = true;
                obdTotalWeight += Number(tw) || 0;
            }
        }
        // Bug 24: tịnh bì thực tế = Net cân đầu ra − Net Weight (Σ OBD)
        var weightMax = Number(item.vehicleWeightMax) || 0;
        var theoreticalTareVal = hasTotalWeight
            ? Math.round(obdTotalWeight - obdTotal).toLocaleString('en-US')
            : '';
        var actualNum = item.vehicleWeightOut != null ? (weightOut - obdTotal) : null;
        var actualTareVal = actualNum != null ? Math.round(actualNum).toLocaleString('en-US') : '';
        // Check tải trọng = K − Σ Net OBD; chỉ số âm (−) mới đỏ, >= 0 đen
        var check = weightMax - obdTotal;
        var checkClass = (check < 0) ? 'check-load is-warn em-check' : 'check-load em-check';
        var checkVal = (obdList.length > 0 || weightMax > 0)
            ? Math.round(check).toLocaleString('en-US')
            : '';
        var obdNetVal = obdList.length > 0 ? Math.round(obdTotal).toLocaleString('en-US') : '';
        var weightMaxVal = weightMax > 0 ? Math.round(weightMax).toLocaleString('en-US') : '';
        var allowed = allowedDiffKg(obdTotal);
        var allowedVal = allowed != null ? allowed.toLocaleString('en-US') : '';
        var theoreticalNum = hasTotalWeight ? (obdTotalWeight - obdTotal) : null;
        var tareDiffVal = (actualNum != null && theoreticalNum != null)
            ? Math.round(actualNum - theoreticalNum).toLocaleString('en-US')
            : '—';
        var goodsType = item.goodsType != null ? item.goodsType : (item.GoodsType != null ? item.GoodsType : 0);
        var netRepeat = item.netWeightRepeat != null ? item.netWeightRepeat : item.NetWeightRepeat;
        var netTruck = item.netWeightTruck != null ? item.netWeightTruck : item.NetWeightTruck;
        var approveStatus = _listVehicles.WeightApproveStatusForRow(goodsType, actualNum, theoreticalNum, allowed, netRepeat, netTruck);
        var approveText = approveStatus || '—';
        var diffClassifyName = item.diffClassifyName || item.DiffClassifyName || '';
        // Đã xử lý vẫn cho sửa phân loại chênh lệch
        var diffClassifyHtml = `<div class="status-dropdown"><button class="dropdown-toggle" data-field="diff-classify" data-options='${jsonDiffClassify}'>${diffClassifyName || 'Chọn phân loại'}</button></div>`;

        var outLines = (typeof _multiWeight !== 'undefined') ? _multiWeight.linesFromItem(item, 1) : [];
        if (!outLines.length && weightOut > 0) outLines = [{ id: 0, weight: weightOut }];
        var weightOutDisplay =
            (typeof _multiWeight !== 'undefined'
                ? _multiWeight.panelHtml({ vehicleId: item.id, kind: 1, label: 'SKU', lines: outLines.slice(0, 1), parentFallback: weightOut, isProcessed: isProcessed, allowAdd: false, compact: true })
                : weightOutVal);

        // #10: đã xử lý vẫn nhập được ghi chú
        var noteHtml = `<textarea class="Note LV_Note" name="Note" data-id="${item.id}" rows="2" placeholder="Ghi chú">${item.note || ''}</textarea>`;

        var tw = (item.listTroughWeight && item.listTroughWeight.length > 0) ? item.listTroughWeight[0] : null;
        var legacyTroughType = tw && tw.troughType != null ? tw.troughType : (item.troughType || '');
        var legacyTroughWeight = '';
        if (tw) {
            legacyTroughWeight =
                `<input class="TroughWeightId" value="${tw.id}" style="display:none;" />
                 <input type="text" class="input-form currency CartoFactory_TroughWeight weight CartoFactory_${item.id}_weight ${isProcessed ? 'disabled' : ''}"
                        maxlength="8" oninput="this.value = this.value.replace(/[^0-9]/g, '').slice(0,8);"
                        value="${tw.vehicleTroughWeight != null ? Number(tw.vehicleTroughWeight).toLocaleString('en-US') : ''}"
                        data-original="${tw.vehicleTroughWeight != null ? Number(tw.vehicleTroughWeight).toLocaleString('en-US') : ''}"
                        placeholder="Vui lòng nhập" ${isProcessed ? 'disabled' : ''} />`;
        }

        var repLines = (typeof _multiWeight !== 'undefined') ? _multiWeight.linesFromItem(item, 2) : [];
        if (!repLines.length && netRepeat != null && Number(netRepeat) > 0) repLines = [{ id: 0, weight: Number(netRepeat) }];
        var trkLines = (typeof _multiWeight !== 'undefined') ? _multiWeight.linesFromItem(item, 3) : [];
        if (!trkLines.length && netTruck != null && Number(netTruck) > 0) trkLines = [{ id: 0, weight: Number(netTruck) }];
        var netRepeatInput = (typeof _multiWeight !== 'undefined')
            ? _multiWeight.panelHtml({ vehicleId: item.id, kind: 2, label: 'Lần', lines: repLines, parentFallback: Number(netRepeat) || 0, isProcessed: false, addText: '+ Thêm lần' })
            : '';
        var netTruckInput = (typeof _multiWeight !== 'undefined')
            ? _multiWeight.panelHtml({ vehicleId: item.id, kind: 3, label: 'Lần', lines: trkLines, parentFallback: Number(netTruck) || 0, isProcessed: false, addText: '+ Thêm lần' })
            : '';

        return `
        <tr class="CartoFactory_${item.id}" data-queue="${formatted2}" data-vehicle-id="${item.id}" data-plate="${item.vehicleNumber || ''}" data-goods-type="${goodsType}" data-obd-net="${obdTotal}" data-weight-max="${weightMax}" data-theoretical-tare="${theoreticalNum != null ? theoreticalNum : ''}" data-allowed-diff="${allowed != null ? allowed : ''}" data-net-repeat="${netRepeat != null ? netRepeat : ''}" data-net-truck="${netTruck != null ? netTruck : ''}">
            <td class="text-left em-plate col-plate"><span class="js-plate-text">${item.vehicleNumber || ''}</span></td>
            <td class="col-auto-obd text-left ship-to-party col-ship-to">${firstShipTo(item)}</td>
            ${formatObdCell(item)}
            <td class="col-user-input weigh-in-cell em-net-in col-net-compact text-right">${weightInInput}</td>
            <td class="col-user-input em-net-out col-net-compact text-right">${weightOutDisplay}</td>
            <td class="text-right tare-diff em-tare-diff" id="TareDiff_${item.id}">${tareDiffVal}</td>
            <td class="text-center weight-approve ${_listVehicles.WeightApproveClass(approveStatus)}" id="WeightApprove_${item.id}">${approveText}</td>
            <td class="col-user-input">
                <div class="status-dropdown">
                    <button class="dropdown-toggle" data-options='${jsonStatus}'>
                        ${item.vehicleWeighingStatusName || ''}
                    </button>
                </div>
            </td>
            <td class="col-auto-obd em-weight-max js-insp-weight-max text-right col-weight-max">${weightMaxVal}</td>
            <td class="col-auto-obd em-net text-right">${obdNetVal}</td>
            <td class="col-auto-obd em-tare-theory text-right">${theoreticalTareVal}</td>
            <td class="text-right em-tare-actual" id="TareActual_${item.id}">${actualTareVal}</td>
            <td class="col-auto-obd em-check text-center ${checkClass}">${checkVal}</td>
            <td class="col-user-input text-left">${noteHtml}</td>
            <td class="col-auto-obd text-right">${allowedVal}</td>
            <td class="col-user-input text-right col-bulk-defer">${netRepeatInput}</td>
            <td class="col-user-input text-right col-bulk-defer">${netTruckInput}</td>
            <td class="col-user-input">${diffClassifyHtml}</td>
            <td class="col-legacy-hidden">${item.driverName || ''}</td>
            <td class="col-legacy-hidden">${formatted}</td>
            <td class="col-legacy-hidden">${legacyTroughType}</td>
            <td class="col-legacy-hidden">${legacyTroughWeight}</td>
        </tr>`;
    }

    // Hàm sắp xếp lại tbody theo QueueNumber tăng dần
    function sortTable_Da_SL() {
        const tbody = document.getElementById("dataBody-1");
        if (!tbody) return;
        const rows = Array.from(tbody.querySelectorAll("tr"));

        rows.sort((a, b) => {
            const timeA = parseDateTime(a.dataset.queue);
            const timeB = parseDateTime(b.dataset.queue);
            return timeA - timeB; // tăng dần
        });

        tbody.innerHTML = "";
        rows.forEach(r => tbody.appendChild(r));
    }

    function sortTable() {
        const tbody = document.getElementById("dataBody-0");
        if (!tbody) return;
        const rows = Array.from(tbody.querySelectorAll("tr"));
        rows.sort((a, b) => {
            const timeA = parseDateTime(a.dataset.queue);
            const timeB = parseDateTime(b.dataset.queue);
            return timeA - timeB;
        });

        tbody.innerHTML = "";
        rows.forEach(r => tbody.appendChild(r));
    }

    // Nhận data mới từ server
    connection.off("ListVehicles_Da_SL");
    connection.on("ListVehicles_Da_SL", function (item) {
        $('.CartoFactory_' + item.id).remove();
        const tbody = document.getElementById("dataBody-1");
        if (tbody) {
            tbody.insertAdjacentHTML("beforeend", renderRow(item, true));
            sortTable_Da_SL();
        }
        _listVehicles.ApplySharedFilter();
    });

    connection.off("ListVehicles");
    connection.on("ListVehicles", function (item) {
        $('.CartoFactory_' + item.id).remove();
        const tbody = document.getElementById("dataBody-0");
        if (tbody) {
            tbody.insertAdjacentHTML("beforeend", renderRow(item, false));
            sortTable();
        }
        _listVehicles.ApplySharedFilter();
    });

    // B5 Đã xử lý → B6 Chưa xử lý: append realtime (không F5)
    connection.off("ListCarCall_Da_SL");
    connection.on("ListCarCall_Da_SL", function (item) {
        $('.CartoFactory_' + item.id).remove();
        const tbody = document.getElementById("dataBody-0");
        if (tbody) {
            tbody.insertAdjacentHTML("beforeend", renderRow(item, false));
            sortTable();
        }
        _listVehicles.ApplySharedFilter();
    });

    connection.off("ListCarCall");
    connection.on("ListCarCall", function (item) {
        $('#dataBody-0').find('.CartoFactory_' + item.id).remove();
        _listVehicles.ApplySharedFilter();
    });
    connection.off("ObdListChanged");
    connection.on("ObdListChanged", function () {
        _listVehicles.ListCartoFactory();
        _listVehicles.ListCartoFactory_Da_SL();
    });

    connection.onreconnecting(error => {
        console.warn("🔄 Đang reconnect...", error);
    });

    connection.onreconnected(connectionId => {
        console.log("✅ Đã reconnect. Connection ID:", connectionId);
    });

    connection.onclose(error => {
        console.error("❌ Kết nối bị đóng.", error);
    });

    function parseDateTime(str) {
        if (!str) return 0;
        // "11:33 17/12/2025"
        const parts = str.split(" ");
        if (parts.length < 2) return 0;
        const [time, date] = parts;
        const hourMin = time.split(":");
        const dayMonthYear = date.split("/");
        if (hourMin.length < 2 || dayMonthYear.length < 3) return 0;

        const [hour, minute] = hourMin.map(Number);
        const [day, month, year] = dayMonthYear.map(Number);

        return new Date(year, month - 1, day, hour, minute).getTime();
    }

    // #10: đã xử lý vẫn lưu được ghi chú
    $(document).on('blur', 'textarea.LV_Note, textarea.Note', function () {
        var $ta = $(this);
        var id = parseInt($ta.attr('data-id') || '0', 10);
        if (!id) {
            var match = ($ta.closest('tr').attr('class') || '').match(/CartoFactory_(\d+)/);
            if (match) id = parseInt(match[1], 10);
        }
        if (!id) return;
        $.ajax({
            url: '/Car/UpdateStatus',
            type: 'post',
            data: { id: id, status: 0, type: 13, weight: 0, Note: $ta.val() },
            success: function (result) {
                if (result.status == 0) _msgalert.success(result.msg);
                else _msgalert.error(result.msg);
            }
        });
    });

    $(document).on('blur', 'input.CartoFactory_TroughWeight', function (e) {
        var element = $(this);
        var originalValue = element.attr('data-original') || "";
        var currentValue = element.val();

        if (currentValue === originalValue) {
            return;
        }

        var TroughWeightId = element.closest('td').find('input.TroughWeightId').val();
        var weight_TroughWeightId = currentValue != undefined ? currentValue.replace(',', '') : 0;
        _listVehicles.UpdateTroughWeight(TroughWeightId, weight_TroughWeightId, element);
    });

    // Net cân đầu ra / Repete / xe tải: multi-weight panel (multi-weight.js)
});
var _listVehicles = {
    init: function () {
        _listVehicles.ListCartoFactory();
        _listVehicles.ListCartoFactory_Da_SL();
    },
    parseKgText: function (text) {
        // Kg nguyên: bỏ "," và "." ngăn cách — tránh 8.000 (vi) bị parse thành 8
        var raw = String(text == null ? '' : text).trim();
        if (!raw || raw === '—' || raw === '-') return null;
        var s = raw.replace(/[^\d]/g, '');
        if (!s) return null;
        var n = parseFloat(s);
        return isNaN(n) ? null : n;
    },
    WeightApproveStatus: function (actualTare, theoreticalTare, allowed) {
        if (actualTare == null || theoreticalTare == null || isNaN(actualTare) || isNaN(theoreticalTare)) return null;
        var diff = actualTare - theoreticalTare;
        if (diff <= -23) return 'Thiếu hàng';
        if (allowed == null || isNaN(allowed)) return null;
        if (diff > allowed * 1.1) return 'PM REVIEWED';
        return 'OK';
    },
    /** Bug 38: Hàng xá dùng |Repete − Truck| ≤ 30. */
    WeightApproveStatusBulk: function (netRepeat, netTruck) {
        if (netRepeat == null || netTruck == null || isNaN(netRepeat) || isNaN(netTruck)) return null;
        return Math.abs(Number(netRepeat) - Number(netTruck)) <= 30 ? 'OK' : 'PM REVIEWED';
    },
    WeightApproveStatusForRow: function (goodsType, actualTare, theoreticalTare, allowed, netRepeat, netTruck) {
        // Hàng xá đủ Repete/Truck → bulk; thiếu (cột đang ẩn) → fallback chênh lệch bì
        if (String(goodsType) === '1') {
            var bulk = _listVehicles.WeightApproveStatusBulk(netRepeat, netTruck);
            if (bulk) return bulk;
        }
        return _listVehicles.WeightApproveStatus(actualTare, theoreticalTare, allowed);
    },
    WeightApproveClass: function (status) {
        if (status === 'OK') return 'approve-ok';
        if (status === 'PM REVIEWED') return 'approve-pm';
        if (status === 'Thiếu hàng' || status === 'SẠC HÀNG') return 'approve-sac';
        return 'muted';
    },
    RefreshWeightApprove: function ($row, id, actualTare) {
        if (!$row || !$row.length) $row = $('.CartoFactory_' + id);
        var goodsType = $row.attr('data-goods-type');
        var status = null;
        var nr = null;
        var nt = null;
        if (String(goodsType) === '1') {
            if (typeof _multiWeight !== 'undefined') {
                var $repP = $row.find('.mw-panel[data-kind="2"]');
                var $trkP = $row.find('.mw-panel[data-kind="3"]');
                if ($repP.length && _multiWeight.panelHasValue($repP)) nr = _multiWeight.sumPanel($repP);
                else {
                    nr = parseFloat($row.attr('data-net-repeat'));
                    if (isNaN(nr)) nr = null;
                }
                if ($trkP.length && _multiWeight.panelHasValue($trkP)) nt = _multiWeight.sumPanel($trkP);
                else {
                    nt = parseFloat($row.attr('data-net-truck'));
                    if (isNaN(nt)) nt = null;
                }
            } else {
                nr = parseFloat($row.attr('data-net-repeat'));
                nt = parseFloat($row.attr('data-net-truck'));
                if (isNaN(nr)) nr = null;
                if (isNaN(nt)) nt = null;
            }
            status = _listVehicles.WeightApproveStatusBulk(nr, nt);
        }
        if (!status) {
            var theoretical = parseFloat($row.attr('data-theoretical-tare'));
            var allowed = parseFloat($row.attr('data-allowed-diff'));
            if (isNaN(theoretical)) {
                theoretical = _listVehicles.parseKgText($row.find('.em-tare-theory').first().text());
                if (theoretical != null) $row.attr('data-theoretical-tare', String(theoretical));
            }
            if (isNaN(allowed)) {
                var obdNetForAllow = parseFloat($row.attr('data-obd-net'));
                if (isNaN(obdNetForAllow)) obdNetForAllow = _listVehicles.parseKgText($row.find('.em-net').first().text());
                if (obdNetForAllow != null && obdNetForAllow > 20000) allowed = 40;
                else if (obdNetForAllow != null && obdNetForAllow > 10000) allowed = 30;
                else if (obdNetForAllow != null && obdNetForAllow > 0) allowed = 20;
                else allowed = null;
                if (allowed != null) $row.attr('data-allowed-diff', String(allowed));
            }
            if (isNaN(theoretical)) theoretical = null;
            if (isNaN(allowed)) allowed = null;
            if (actualTare == null) {
                actualTare = _listVehicles.parseKgText($row.find('#TareActual_' + id + ', .em-tare-actual').first().text());
            }
            if (actualTare == null) {
                var $outPanel = $row.find('.mw-panel[data-kind="1"]');
                var weightOut = null;
                if ($outPanel.length && typeof _multiWeight !== 'undefined' && _multiWeight.panelHasValue($outPanel)) {
                    weightOut = _multiWeight.sumPanel($outPanel);
                } else {
                    weightOut = _listVehicles.parseKgText(($row.find('input.VehicleWeightOut').val() || ''));
                }
                var obdNet = parseFloat($row.attr('data-obd-net'));
                if (isNaN(obdNet)) obdNet = _listVehicles.parseKgText($row.find('.em-net').first().text());
                if (obdNet == null) obdNet = 0;
                if (weightOut != null) actualTare = weightOut - obdNet;
            }
            status = _listVehicles.WeightApproveStatus(actualTare, theoretical, allowed);
        }
        var $cell = $row.find('td.weight-approve').first();
        if (!$cell.length) $cell = $row.find('#WeightApprove_' + id);
        if (!$cell.length) $cell = $('#WeightApprove_' + id);
        if (!$cell.length) return;
        $cell.text(status || '—')
            .removeClass('muted approve-ok approve-pm approve-sac')
            .addClass(_listVehicles.WeightApproveClass(status));
    },
    UpdateNetWeightRepeatTruck: function (id, netWeightRepeat, netWeightTruck, $rep, $trk) {
        $.ajax({
            url: '/Car/UpdateNetWeightRepeatTruck',
            type: 'post',
            data: { id: id, netWeightRepeat: netWeightRepeat, netWeightTruck: netWeightTruck },
            success: function (result) {
                if (result && result.status == 0) {
                    _msgalert.success(result.msg || 'cập nhật thành công');
                    if ($rep && $rep.length) $rep.attr('data-original', $rep.val() || '');
                    if ($trk && $trk.length) $trk.attr('data-original', $trk.val() || '');
                    var $row = $('.CartoFactory_' + id).first();
                    _listVehicles.RefreshWeightApprove($row, id, null);
                } else {
                    _msgalert.error((result && result.msg) || 'cập nhật không thành công');
                }
            },
            error: function () {
                _msgalert.error('cập nhật không thành công');
            }
        });
    },
    ApplyFilter: function (tableSel, inputSel, goodsSel) {
        var q = ($(inputSel).val() || '').trim().toLowerCase();
        var g = $(goodsSel).val() || '';
        $(tableSel).find('tbody tr').each(function () {
            var $tr = $(this);
            var plate = $tr.find('.em-plate').text().toLowerCase();
            var obd = '';
            $tr.find('.obd-token__chip-text').each(function () { obd += ' ' + $(this).text().toLowerCase(); });
            var goods = String($tr.attr('data-goods-type') == null ? '' : $tr.attr('data-goods-type'));
            var textOk = !q || plate.indexOf(q) >= 0 || obd.indexOf(q) >= 0;
            var goodsOk = !g || goods === String(g);
            // Class riêng — không dùng .toggle() để khỏi lẫn với thu gọn 5 dòng
            $tr.toggleClass('wi-filter-hide', !(textOk && goodsOk));
        });
    },
    ApplySharedFilter: function () {
        _listVehicles.ApplyFilter('#data_chua_xu_ly', '#input_list_vehicles_filter', '#goods_filter_shared');
        _listVehicles.ApplyFilter('#data_da_xu_ly', '#input_list_vehicles_filter', '#goods_filter_shared');
        _listVehicles.RefreshPendingRowsToggle();
        _listVehicles.SyncProcessedToggleLabel();
    },
    CountPendingRows: function () {
        return $('#data_chua_xu_ly tbody tr').not('.wi-filter-hide').length;
    },
    CountProcessedRows: function () {
        return $('#data_da_xu_ly tbody tr').not('.wi-filter-hide').length;
    },
    SyncPendingToggleLabel: function () {
        var $btn = $('#lv_pending_section .js-lv-pending-toggle');
        if (!$btn.length) return;
        var n = _listVehicles.CountPendingRows();
        var hidden = Math.max(0, n - 5); // số xe ngoài 5 dòng đang hiện
        var expanded = $btn.attr('aria-expanded') === 'true';
        $btn.text(expanded ? ('Thu gọn [' + hidden + '] xe') : ('Xem thêm [' + hidden + '] xe'));
    },
    SyncProcessedToggleLabel: function () {
        var $btn = $('#lv_processed_section .js-lv-processed-toggle');
        if (!$btn.length) return;
        var n = _listVehicles.CountProcessedRows();
        if (n <= 0) {
            $btn.hide();
            return;
        }
        $btn.show();
        var expanded = $btn.attr('aria-expanded') === 'true';
        $btn.text(expanded ? ('Thu gọn [' + n + '] xe') : ('Xem thêm [' + n + '] xe'));
    },
    MarkPendingOverflowRows: function () {
        var $section = $('#lv_pending_section');
        var collapsed = $section.hasClass('is-wi-rows-collapsed');
        var visibleIdx = 0;
        $('#data_chua_xu_ly tbody tr').each(function () {
            var $tr = $(this);
            $tr.removeClass('wi-row-overflow');
            if ($tr.hasClass('wi-filter-hide')) return;
            visibleIdx++;
            if (collapsed && visibleIdx > 5) $tr.addClass('wi-row-overflow');
        });
    },
    /** >5 bản ghi chờ XL: hiện nút giữa dưới table; mặc định thu 5 dòng; realtime cũng cập nhật */
    RefreshPendingRowsToggle: function () {
        var $section = $('#lv_pending_section');
        var $footer = $('#lv_pending_footer');
        var $btn = $section.find('.js-lv-pending-toggle');
        if (!$section.length || !$btn.length) return;
        var rowCount = _listVehicles.CountPendingRows();
        if (rowCount > 5) {
            $footer.show();
            $btn.show();
            var expanded = $btn.attr('aria-expanded') === 'true';
            if (expanded) $section.removeClass('is-wi-rows-collapsed');
            else $section.addClass('is-wi-rows-collapsed');
            _listVehicles.MarkPendingOverflowRows();
            _listVehicles.SyncPendingToggleLabel();
        } else {
            $footer.hide();
            $btn.hide();
            $('#data_chua_xu_ly tbody tr').removeClass('wi-row-overflow');
            if ($btn.attr('aria-expanded') !== 'true') {
                $section.addClass('is-wi-rows-collapsed');
                $btn.attr('aria-expanded', 'false');
            }
            _listVehicles.SyncPendingToggleLabel();
        }
    },
    RestorePendingToggle: function (expanded) {
        var $section = $('#lv_pending_section');
        var $btn = $section.find('.js-lv-pending-toggle');
        if (!$section.length) return;
        if (expanded) {
            $section.removeClass('is-wi-rows-collapsed');
            $btn.attr('aria-expanded', 'true');
        } else {
            $section.addClass('is-wi-rows-collapsed');
            $btn.attr('aria-expanded', 'false');
        }
    },
    RestoreProcessedToggle: function (expanded) {
        var $section = $('#lv_processed_section');
        var $btn = $section.find('.js-lv-processed-toggle');
        if (!$section.length) return;
        if (expanded) {
            $section.removeClass('is-processed-collapsed');
            $btn.attr('aria-expanded', 'true');
        } else {
            $section.addClass('is-processed-collapsed');
            $btn.attr('aria-expanded', 'false');
        }
        _listVehicles.SyncProcessedToggleLabel();
    },
    ListCartoFactory: function () {
        var model = {
            VehicleNumber: "",
            PhoneNumber: "",
            VehicleStatus: 0,
            LoadType: null,
            VehicleWeighingType: 0,
            VehicleTroughStatus: 0,
            TroughType: null,
            VehicleWeighingStatus: null,
            LoadingStatus: 0,
            VehicleWeighedstatus: 0,
            type: 0,
        }
        $.ajax({
            url: "/ListCar/ListVehiclesisLoading",
            type: "post",
            data: { SearchModel: model },
            success: function (result) {
                $('#imgLoading').hide();
                var pendingExpanded = $('#lv_pending_section .js-lv-pending-toggle').attr('aria-expanded') === 'true';
                $('#data_chua_xu_ly').html(result);
                _listVehicles.RestorePendingToggle(pendingExpanded);
                _listVehicles.ApplySharedFilter();
            },
            error: function (XMLHttpRequest, textStatus, errorThrown) {
                console.log("Status: " + textStatus);
            }
        });
    },
    ListCartoFactory_Da_SL: function () {
        var model = {
            VehicleNumber: "",
            PhoneNumber: "",
            VehicleStatus: 0,
            LoadType: null,
            VehicleWeighingType: 0,
            VehicleTroughStatus: 0,
            TroughType: null,
            VehicleWeighingStatus: 0,
            LoadingStatus: 0,
            VehicleWeighedstatus: 0,
            type: 1,

        }
        $.ajax({
            url: "/ListCar/ListVehiclesisLoading",
            type: "post",
            data: { SearchModel: model },
            success: function (result) {
                $('#imgLoading').hide();
                var processedExpanded = $('#lv_processed_section .js-lv-processed-toggle').attr('aria-expanded') === 'true';
                $('#data_da_xu_ly').html(result);
                _listVehicles.RestoreProcessedToggle(processedExpanded);
                _listVehicles.ApplySharedFilter();
            },
            error: function (XMLHttpRequest, textStatus, errorThrown) {
                console.log("Status: " + textStatus);
            }
        });
    },
    UpdateStatus: function (id, status, type, weight, note) {
        $.ajax({
            url: "/Car/UpdateStatus",
            type: "post",
            data: { id: id, status: status, type: type, weight: 0, Note: note },
            success: function (result) {
                if (result.status == 0) {
                    _msgalert.success(result.msg)

                } else {
                    _msgalert.error(result.msg)
                }
            },
            error: function (XMLHttpRequest, textStatus, errorThrown) {
                console.log("Status: " + textStatus);
            }
        });
    },
    UpdateTroughWeight: function (id, weight_TroughWeightId, element) {
        $.ajax({
            url: "/Car/UpdateTroughWeight",
            type: "post",
            data: { id: id, VehicleTroughWeight: weight_TroughWeightId },
            success: function (result) {
                if (result.status == 0) {
                    _msgalert.success(result.msg);
                    // Update data-original with the newly saved value
                    if (element) {
                        element.closest('td').find('input.CartoFactory_TroughWeight').attr('data-original', weight_TroughWeightId);
                    }
                } else {
                    _msgalert.error(result.msg);
                }
            },
            error: function (XMLHttpRequest, textStatus, errorThrown) {
                console.log("Status: " + textStatus);
            }
        });
    },
    CancelTroughWeight: function (id, element) {
        var $input = element.closest('td').find('input.CartoFactory_TroughWeight');
        var originalValue = $input.data('original') || "";
        $input.val(originalValue);
        _msgalert.success("Đã hủy thao tác và khôi phục số liệu ban đầu.");

        // Optionally still call the server API if it performs necessary cleanup
        $.ajax({
            url: "/Car/CancelTroughWeight",
            type: "post",
            data: { id: id },
            success: function (result) {
                // If the server returns a definitive 'original' value, we can sync it here too
                if (result.status == 0 && result.data !== undefined) {
                    $input.val(result.data);
                    $input.attr('data-original', result.data);
                }
            }
        });
    },
    autoRowspanWithCondition: function (tableId, colIndexes, compareCols) {
        const table = document.getElementById(tableId);
        if (!table) return;

        const rows = Array.from(table.querySelectorAll("tbody tr"));

        // Khởi tạo object lưu text các cột compare của hàng trước
        let prevRowCompareText = {};

        rows.forEach(row => {
            colIndexes.forEach(colIndex => {
                if (row.cells[colIndex]) {
                    row.cells[colIndex].style.display = "";
                    row.cells[colIndex].rowSpan = 1;
                }
            });
        });

        colIndexes.forEach(colIndex => {
            let prevCell = null;
            let prevText = "";
            let span = 1;

            rows.forEach(row => {
                const cell = row.cells[colIndex];
                if (!cell) return;

                // Lấy text sạch
                const text = cell.innerText.replace(/\s+/g, ' ').trim();

                // Kiểm tra điều kiện các cột compareCols có giống nhau
                const sameAll = compareCols.every(c => {
                    const compareCell = row.cells[c];
                    if (!compareCell) return false;
                    const compareText = compareCell.innerText.replace(/\s+/g, ' ').trim();
                    return compareText === prevRowCompareText[c];
                });

                if (text === prevText && sameAll && prevCell != null) {
                    span++;
                    prevCell.rowSpan = span;
                    cell.style.display = "none"; // ẩn ô trùng
                } else {
                    prevText = text;
                    prevCell = cell;
                    span = 1;

                    // Lưu text của các cột so sánh cho hàng này
                    compareCols.forEach(c => {
                        const compareCell = row.cells[c];
                        prevRowCompareText[c] = compareCell ? compareCell.innerText.replace(/\s+/g, ' ').trim() : '';
                    });
                }
            });
        });
    },
    UpdateDiffClassify: function (id, diffClassify) {
        $.ajax({
            url: "/Car/UpdateDiffClassify",
            type: "post",
            data: { id: id, diffClassify: diffClassify },
            success: function (result) {
                if (result.status == 0) _msgalert.success(result.msg);
                else _msgalert.error(result.msg);
            },
            error: function () {
                _msgalert.error("Cập nhật không thành công");
            }
        });
    },
    UpdateVehicleWeightIn: function (id, vehicleWeightIn, element) {
        $.ajax({
            url: "/Car/UpdateVehicleWeightIn",
            type: "post",
            data: { id: id, VehicleWeightIn: vehicleWeightIn },
            success: function (result) {
                if (result.status == 0) {
                    _msgalert.success(result.msg);
                    if (element) {
                        var n = parseFloat(String(vehicleWeightIn).replace(/[^\d]/g, ''));
                        var formatted = (!isNaN(n) && n > 0) ? Math.round(n).toLocaleString('en-US') : '';
                        element.val(formatted);
                        element.attr('data-original', formatted);
                    }
                } else {
                    _msgalert.error(result.msg);
                }
            },
            error: function () {
                _msgalert.error("Cập nhật Net cân vào không thành công");
            }
        });
    },
    UpdateVehicleWeightOut: function (id, vehicleWeightOut, element) {
        var status_type = 0
        $.ajax({
            url: "/Car/UpdateVehicleWeightOut",
            type: "post",
            data: { id: id, VehicleWeightOut: vehicleWeightOut },
            success: function (result) {
                status_type = result.status;
                if (result.status == 0) {
                    _msgalert.success(result.msg)
                    if (element) {
                        element.attr('data-original', element.val());
                        var $row = element.closest('tr');
                        var weightOut = parseFloat(vehicleWeightOut) || 0;
                        var obdNet = parseFloat($row.attr('data-obd-net'));
                        if (isNaN(obdNet)) obdNet = 0;
                        var actualTare = weightOut - obdNet;
                        $('#TareActual_' + id).text(Math.round(actualTare).toLocaleString('en-US'));
                        var theoretical = parseFloat($row.attr('data-theoretical-tare'));
                        $('#TareDiff_' + id).text(isNaN(theoretical) ? '—' : Math.round(actualTare - theoretical).toLocaleString('en-US'));
                        _listVehicles.RefreshWeightApprove($row, id, actualTare);
                    }
                    $.magnificPopup.close();
                } else {
                    _msgalert.error(result.msg)
                }
            },
            error: function (XMLHttpRequest, textStatus, errorThrown) {
                console.log("Status: " + textStatus);
            }
        });
        return status_type;
    },
}