// #22: 0 STT | 1 KH | 2 LX | 3 BS | 4 Giờ | 5 OBD | 6 Tổng Net | 7 Máng (+loa) | 8 Trạng thái | 9 Tài xanh/thường | 10 Phân loại hàng | 11 Kiểm đếm | 12 Xe nâng | 13 Ghi chú
// Không gộp Máng (7) — mỗi máng 1 dòng + loa riêng. Không gộp Ghi chú (13).
/* Bug 45: cột — TT Đăng tài, Ship-to, Lái xe, Biển, Nhóm tài, Phân loại, OBD, Net, Máng(8), TT, Kiểm đếm, Xe nâng, Ghi chú */
/* Không rowspan Trạng thái (9): droplist phải nằm đúng hàng S1 cùng Chọn máng */
var CAR_CALL_ROWSPAN_COLS = [0, 1, 2, 3, 4, 5, 6, 7, 10, 11, 12];
var CAR_CALL_COMPARE_COLS = [0, 1, 2, 3, 7];

$(document).ready(function () {
    _cartcalllist.init();
    if (typeof _obdToken !== 'undefined') {
        _obdToken.bindEvents();
    }
    var input_chua_xu_ly = document.getElementById("input_chua_xu_ly");
    input_chua_xu_ly.addEventListener("keypress", function (event) {
        // If the user presses the "Enter" key on the keyboard
        if (event.key === "Enter") {
            // Cancel the default action, if needed
            event.preventDefault();
            // Trigger the button element with a click
            _cartcalllist.ListCartoFactory();
        }
    });
    input_chua_xu_ly.addEventListener("keyup", function (event) {
        _cartcalllist.ListCartoFactory();
    });
    var input_da_xu_ly = document.getElementById("input_da_xu_ly");
    input_da_xu_ly.addEventListener("keypress", function (event) {
        // If the user presses the "Enter" key on the keyboard
        if (event.key === "Enter") {
            // Cancel the default action, if needed
            event.preventDefault();
            // Trigger the button element with a click
            _cartcalllist.ListCartoFactory_Da_SL();
        }
    });
    input_da_xu_ly.addEventListener("keyup", function (event) {
        _cartcalllist.ListCartoFactory_Da_SL();
    });
    let $menu = null;
    let $currentBtn = null;
    let $scrollClosers = $();

    // 🕵️ Lắng nghe sự kiện toàn cục để đóng menu khi cần
    $(window).on('resize.dropdown', function () {
        if ($menu) closeMenu();
    });

    function openStatusDropdown($btn, $anchor) {
        if (!$btn || !$btn.length) return;
        if ($btn.hasClass("disabled") || $btn.is(":disabled")) return;

        var optsData = $btn.attr('data-options') || $btn.data('options');
        var options = [];
        try {
            if (Array.isArray(optsData)) options = optsData;
            else if (typeof optsData === 'string' && optsData.trim()) options = JSON.parse(optsData);
            else if (optsData && typeof optsData === 'object') options = optsData;
        } catch (err) {
            console.error('dropdown options parse error', err);
            return;
        }
        if (!options || !options.length) return;

        const currentText = $.trim($btn.text());
        // Neo theo phần tử đang click (icon Edit / nút) — tránh offset 0 khi nút display:none
        var $pos = ($anchor && $anchor.length) ? $anchor : $btn;
        if ($pos.is(':hidden') || ($pos.outerWidth() === 0 && $pos.outerHeight() === 0)) {
            $pos = $btn.closest('.mang-with-loa, .status-dropdown').first();
            if (!$pos.length) $pos = $btn;
        }

        if ($menu) closeMenu();
        $currentBtn = $btn;

        $menu = $('<div class="dropdown-menu"><ul></ul></div>');
        const $ul = $menu.find('ul');

        var btnType = $btn.attr('data-type');
        var occupied = {};
        var occupiedBy = {};
        var $rowBtn = $btn.closest('tr');
        var editingTroughNo = $btn.attr('data-trough-no')
            || _cartcalllist.rowTroughNo($rowBtn)
            || _cartcalllist.parseTroughNo(currentText)
            || '';
        if (btnType == '1') {
            var exceptId = ($rowBtn.attr('data-id') || '').trim();
            if (!exceptId) {
                var rowCls = $rowBtn.attr('class') || '';
                var idMatch = rowCls.match(/CartoFactory_(\d+)/);
                if (idMatch) exceptId = idMatch[1];
            }
            try {
                var occInfo = _cartcalllist.getSelectedTroughsForDropdown(exceptId) || {};
                occupied = (occInfo.occupied != null) ? occInfo.occupied : {};
                occupiedBy = occInfo.by || {};
            } catch (errOcc) {
                console.error('getSelectedTroughsForDropdown', errOcc);
                occupied = {};
                occupiedBy = {};
            }
            // S1 của chính xe + mọi máng chỉ nằm ở S2 lịch sử của chính xe → luôn cho chọn lại
            if (editingTroughNo) delete occupied[String(editingTroughNo)];
            if (exceptId) {
                $('#dataBody-0 tr[data-id="' + exceptId + '"][data-trough-closed="1"]').each(function () {
                    var tn = _cartcalllist.rowTroughNo($(this));
                    if (!tn) return;
                    // Chỉ mở khóa nếu không có XE KHÁC đang giữ S1 máng đó
                    var holder = occupiedBy[tn];
                    if (!holder || String(holder.vehicleId) === String(exceptId)) {
                        delete occupied[tn];
                    }
                });
            }
        }
        // Luôn show đủ option — khóa máng S1 xe khác + hiện biển số
        options.forEach(function (opt) {
            var key = String(opt.value);
            var busy = btnType == '1' && key !== '0' && !!occupied[key];
            var isActive = !busy && (
                opt.text === currentText
                || ('Máng ' + opt.value) === currentText
                || (opt.value == '9' && currentText === 'Hàng xá')
                || (opt.value == '0' && (currentText === 'Chọn máng' || !editingTroughNo))
                || (editingTroughNo && key === String(editingTroughNo))
            );
            var $li = $('<li>')
                .addClass('status-option')
                .attr('data-value', opt.value)
                .toggleClass('active', !!isActive)
                .toggleClass('is-busy', busy)
                .appendTo($ul);
            if (busy) {
                var who = occupiedBy[key];
                var plate = (who && who.plate) ? String(who.plate).trim() : '';
                $li.empty()
                    .append(document.createTextNode(opt.text))
                    .append($('<span class="busy-plate">').text(plate ? ('· ' + plate) : '· Đang có xe'));
                $li.attr('title', plate ? ('Xe ' + plate + ' đang giữ máng này') : 'Máng đang có xe khác');
            } else {
                $li.text(opt.text);
            }
        });
        if (!$ul.children().length) {
            $('<li class="is-busy">Không có máng</li>').appendTo($ul);
        }

        // Neo fixed đúng nút đang click — thiếu chỗ thì xổ lên/xuống tại chỗ + scroll trong menu
        if (btnType == '1') $menu.addClass('mang-droplist');
        $menu.css({
            position: 'fixed',
            display: 'block',
            visibility: 'hidden',
            zIndex: 999999,
            margin: 0,
            maxHeight: 'none',
            overflowY: 'hidden',
            minWidth: btnType == '1' ? '260px' : ''
        }).appendTo('body');

        var anchorEl = ($btn && $btn[0]) ? $btn[0] : null;
        var rect = (anchorEl && anchorEl.getBoundingClientRect) ? anchorEl.getBoundingClientRect() : null;
        if (!rect || (rect.width === 0 && rect.height === 0)) {
            anchorEl = ($pos && $pos[0]) ? $pos[0] : null;
            rect = (anchorEl && anchorEl.getBoundingClientRect) ? anchorEl.getBoundingClientRect() : null;
        }
        if (!rect) {
            $menu.css({ top: 8, left: 8, visibility: 'visible' });
            return;
        }

        var pad = 8;
        var winH = window.innerHeight || $(window).height() || 800;
        var winW = window.innerWidth || $(window).width() || 1200;
        var naturalH = $menu.outerHeight() || 250;
        var menuW = Math.max($menu.outerWidth() || 140, btnType == '1' ? 260 : 140);
        var spaceBelow = Math.max(0, winH - rect.bottom - pad);
        var spaceAbove = Math.max(0, rect.top - pad);
        // Ưu tiên xổ xuống; chỉ xổ lên khi dưới không đủ và trên rộng hơn
        var openUp = spaceBelow < Math.min(naturalH, 180) && spaceAbove > spaceBelow;
        var avail = openUp ? spaceAbove : spaceBelow;
        if (avail < 120) avail = Math.max(spaceBelow, spaceAbove, 120);
        var maxH = Math.max(120, Math.min(naturalH, avail));
        $menu.css({ maxHeight: maxH + 'px', overflowY: 'auto', width: menuW + 'px' });
        var menuH = Math.min($menu.outerHeight() || maxH, maxH);

        // Luôn neo vào cạnh nút — không bao giờ đẩy menu sang row khác / mép màn hình tự do
        var cssTop = openUp ? (rect.top - menuH - 2) : (rect.bottom + 2);
        var cssLeft = rect.left;
        if (cssLeft + menuW + pad > winW) cssLeft = Math.max(pad, rect.right - menuW);
        if (cssLeft < pad) cssLeft = pad;
        $menu.toggleClass('drop-up', !!openUp);
        $menu.css({
            top: cssTop,
            left: cssLeft,
            visibility: 'visible'
        });

        $scrollClosers = $btn.parents().filter(function () {
            var ov = $(this).css('overflow') + $(this).css('overflow-y');
            return /auto|scroll/.test(ov);
        });
        $scrollClosers.on('scroll.dropdown', function () {
            closeMenu();
        });
        $(window).on('scroll.dropdown', function () {
            closeMenu();
        });
    }

    $(document).on('click', '.status-dropdown .dropdown-toggle', function (e) {
        e.stopPropagation();
        openStatusDropdown($(this), $(this));
    });

    $(document).on('click', '.dropdown-menu li', function (e) {
        e.stopPropagation();
        if ($(this).hasClass('is-busy')) return;
        $(this).closest('ul').find('li').removeClass('active');
        $(this).addClass('active');

        if ($menu && $currentBtn) {
            const $active = $(this);
            if ($active.length) {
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

                var type = $currentBtn.attr('data-type');

                if (type == '1') {
                    // S1: chọn / nhả máng — không reload full table (tránh giật hàng)
                    // SignalR ListCarCall cập nhật đúng cụm row tại chỗ
                    $.ajax({
                        url: "/Car/UpdateStatus",
                        type: "post",
                        data: { id: id_row, status: val_TT, type: 4, weight: 0 },
                        success: function (result) {
                            if (result.status == 0) {
                                _msgalert.success(result.msg);
                            } else {
                                _msgalert.error(result.msg);
                            }
                        },
                        error: function (XMLHttpRequest, textStatus) {
                            console.log("Status: " + textStatus);
                        }
                    });
                } else {
                    var weight = $('.CartoFactory_' + id_row).find('input.weight').val() != undefined ? $('.CartoFactory_' + id_row).find('input.weight').val().replaceAll(",", "") : 0;
                    var note = null;

                    // ✅ Gọi API update trạng thái máng (type 6)
                    $.ajax({
                        url: "/Car/UpdateStatus",
                        type: "post",
                        data: { id: id_row, status: val_TT, type: 6, weight: weight > 0 ? weight.replaceAll(",", "") : weight, Note: note },
                        success: function (result) {
                            if (result.status == 0) {
                                _msgalert.success(result.msg);
                                if ($currentBtn != null) {
                                    $currentBtn
                                        .text(text)
                                        .removeClass(function (_, old) {
                                            return (old.match(/(^|\s)status-\S+/g) || []).join(' ');
                                        })
                                        .addClass(($active.attr('class') || '').split(/\s+/).filter(function (c) { return c !== 'active'; })[0] || '');
                                }
                                // Hoàn thành (0): rời bảng chờ → Đã xử lý (SignalR ListCarCall_Da_SL)
                                // Blank (3): rời Đã xử lý → bảng chờ (SignalR ListCarCall)
                                if (String(val_TT) === '0') {
                                    $('#dataBody-0').find('.CartoFactory_' + id_row).remove();
                                } else if (String(val_TT) === '3') {
                                    $('#dataBody-1').find('.CartoFactory_' + id_row).remove();
                                }
                            } else {
                                _msgalert.error(result.msg);
                            }
                        },
                        error: function (XMLHttpRequest, textStatus, errorThrown) {
                            console.log("Status: " + textStatus);
                        }
                    });

                    // Ngắt máng (5): nhả máng hiện tại ngay — clear UI current (không đụng dòng lịch sử)
                    if (String(val_TT) === '5') {
                        var $cur = $row.attr('data-trough-current') === '1'
                            ? $row
                            : $('#dataBody-0 tr.CartoFactory_' + id_row + '[data-trough-current="1"]');
                        $cur.attr('data-trough-no', '');
                        $cur.find("button.dropdown-toggle[data-type='1']:not(.js-hist-mang-btn)").text('Chọn máng');
                        $cur.find('.mang-loa-slot').empty();
                    }
                    requestAnimationFrame(function () {
                        _cartcalllist.initMangStatus();
                    });
                }
            }
        }
        closeMenu();
    });

    // 🚫 Chặn đóng menu khi click vào input phụ
    $(document).on('click', '.dropdown-menu .extra-weight input', function (e) {
        e.stopPropagation();
    });


    // Đóng menu khi click ra ngoài
    $(document).on('click', function () {
        closeMenu();
    });

    function closeMenu() {
        if ($menu) {
            $menu.remove();
            $menu = null;
            if ($scrollClosers && $scrollClosers.length) $scrollClosers.off('scroll.dropdown');
            $scrollClosers = $();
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
    const AllCode = [
        { Description: "Chọn máng", CodeValue: "0" },
        { Description: "Máng 1", CodeValue: "1" },
        { Description: "Máng 2", CodeValue: "2" },
        { Description: "Máng 3", CodeValue: "3" },
        { Description: "Máng 4", CodeValue: "4" },
        { Description: "Máng 5", CodeValue: "5" },
        { Description: "Máng 6", CodeValue: "6" },
        { Description: "Máng 7", CodeValue: "7" },
        { Description: "Máng 8", CodeValue: "8" },
        { Description: "Hàng xá", CodeValue: "9" },
    ];
    const AllCode2 = [
        { Description: "Blank", CodeValue: "3" },
        { Description: "Đã gọi", CodeValue: "1" },
        { Description: "Hoàn thành", CodeValue: "0" },
        { Description: "Ngắt máng", CodeValue: "5" },
    ];
    // Đã xử lý: chỉ Blank (đưa về chờ) + Hoàn thành
    const AllCodeProcessed = [
        { Description: "Blank", CodeValue: "3" },
        { Description: "Hoàn thành", CodeValue: "0" },
    ];
    // Create a new array of objects in the desired format
    const options = AllCode.map(allcode => ({
        text: allcode.Description,
        value: allcode.CodeValue
    }));
    const options2 = AllCode2.map(allcode2 => ({
        text: allcode2.Description,
        value: allcode2.CodeValue
    }));
    const optionsProcessed = AllCodeProcessed.map(function (x) {
        return { text: x.Description, value: x.CodeValue };
    });
    const jsonString = JSON.stringify(options);
    const jsonString2 = JSON.stringify(options2);
    const jsonStringProcessed = JSON.stringify(optionsProcessed);

    var obdIconSvg = '<span class="car-call-obd__icon" aria-hidden="true"><svg viewBox="0 0 16 16" fill="none" xmlns="http://www.w3.org/2000/svg"><rect x="2.5" y="2" width="11" height="12" rx="1.5" stroke="#22c55e" stroke-width="1.4"/><path d="M5 5.5h6M5 8h6M5 10.5h4" stroke="#22c55e" stroke-width="1.3" stroke-linecap="round"/></svg></span>';

    function formatObdCell(item) {
        if (typeof _obdToken !== 'undefined') {
            return _obdToken.formatTd(item, 'car-call-obd obd-col');
        }
        return '<td class="car-call-obd obd-col"></td>';
    }

    function obdNetRounded(item) {
        var list = (item && (item.obdList || item.ObdList)) || [];
        var sum = 0;
        for (var i = 0; i < list.length; i++) {
            var n = list[i].netWeight != null ? list[i].netWeight : list[i].NetWeight;
            sum += (typeof _obdToken !== 'undefined') ? _obdToken.parseNetWeight(n) : (parseFloat(n) || 0);
        }
        if (!list.length) return '';
        return Math.round(sum).toLocaleString('vi-VN');
    }
    function obdReadonlyCell(item) {
        var list = (item && (item.obdList || item.ObdList)) || [];
        var chips = '';
        for (var i = 0; i < list.length; i++) {
            var d = list[i].delivery || list[i].Delivery || '';
            chips += '<span class="obd-token__chip"><span class="obd-token__chip-text">' + d + '</span></span>';
        }
        return '<td class="car-call-obd obd-col"><div class="obd-token obd-token--readonly" data-readonly="1"><div class="obd-token__chips">' + chips + '</div></div></td>';
    }
    function goodsTypeLabel(item) {
        var name = item.goodsTypeName || item.GoodsTypeName || '';
        if (name) return name;
        var g = item.goodsType != null ? item.goodsType : item.GoodsType;
        if (g == 1 || g === '1') return 'Hàng xá';
        return 'Hàng bao';
    }
    function loadTypeLabel(item) {
        var name = item.loadTypeName || item.LoadTypeName || '';
        if (name) return name;
        var g = item.loadType != null ? item.loadType : item.LoadType;
        if (g == 0 || g === '0') return 'Xanh';
        if (g == 1 || g === '1') return 'Thường';
        if (g == 2 || g === '2') return 'Đỏ';
        return '';
    }
    function firstShipToName(item) {
        var list = item.obdList || item.ObdList || [];
        for (var i = 0; i < list.length; i++) {
            var nm = (list[i].shipToPartyName || list[i].ShipToPartyName || '').trim();
            if (nm) return nm;
        }
        for (var j = 0; j < list.length; j++) {
            var code = (list[j].shipToParty || list[j].ShipToParty || '').trim();
            if (code) return code;
        }
        return item.firstObdShipToName || item.FirstObdShipToName || item.firstObdShipTo || item.FirstObdShipTo || '';
    }
    function driverCellHtml(item) {
        var name = item.driverName || item.DriverName || '';
        var phone = (item.phoneNumber || item.PhoneNumber || '').trim();
        if (phone) {
            return name + '<br/><span class="driver-phone" style="font-size:12px;color:#4b5563">' + phone + '</span>';
        }
        return name;
    }
    function isValidTroughNo(troughNo) {
        if (troughNo == null || troughNo === '') return false;
        var n = parseInt(troughNo, 10);
        return !isNaN(n) && n >= 1 && n <= 9;
    }
    function troughLabelText(troughNo) {
        // 0/null/invalid → chưa chọn (dropdown chỉ có 1–8 + Hàng xá)
        if (!isValidTroughNo(troughNo)) return 'Chọn máng';
        if (String(troughNo) === '9' || parseInt(troughNo, 10) === 9) return 'Hàng xá';
        return 'Máng ' + parseInt(troughNo, 10);
    }
    /** HTML lịch sử máng: tên trái + số lần phải; hover: Xe {biển số} đã di chuyển vào {x} lần. */
    function troughHistLabelHtml(troughNo, visitCount, plate) {
        var base = troughLabelText(troughNo);
        if (base === 'Chọn máng') {
            return '<p class="mang-hist-label" style="font-size:13px!important">' + base + '</p>';
        }
        var n = parseInt(visitCount, 10);
        if (isNaN(n) || n < 1) n = 1;
        var plateSafe = String(plate || '').replace(/"/g, '&quot;').replace(/</g, '&lt;');
        var tip = 'Xe ' + plateSafe + ' đã di chuyển vào ' + n + ' lần';
        return '<p class="mang-hist-label mang-hist-row" title="' + tip + '">'
            + '<span class="mang-hist-name">' + base + '</span>'
            + '<span class="mang-hist-count">' + n + '</span>'
            + '</p>';
    }

    function staffCells(item, isProcessed) {
        var checker = (item.checkerName || item.CheckerName || '');
        var fork = (item.forkliftName || item.ForkliftName || '');
        // Kiểm đếm + Xe nâng: nhập tay, không auto-fill ID đăng nhập
        if (isProcessed) return '<td>' + checker + '</td><td>' + fork + '</td>';
        return '<td><input type="text" class="CheckerName" value="' + String(checker).replace(/"/g, '&quot;') + '" placeholder="Kiểm đếm" /></td>'
            + '<td><input type="text" class="ForkliftName" value="' + String(fork).replace(/"/g, '&quot;') + '" placeholder="Xe nâng" /></td>';
    }
    // Hàm render row: current TroughType trước, lịch sử đã ngắt sau (không chiếm máng)
    function renderRow(item, isProcessed) {
        var html = ``;
        var stt = (item.loadingOrder != null && Number(item.loadingOrder) > 0) ? item.loadingOrder : (item.displayStt != null ? item.displayStt : item.recordNumber);
        var queue = (item.loadingOrder != null && Number(item.loadingOrder) > 0) ? item.loadingOrder : item.recordNumber;
        var audioMang = item.audioPathMang || item.AudioPathMang || '';
        var loadLbl = loadTypeLabel(item);
        var goodsLbl = goodsTypeLabel(item);
        var history = item.listTroughWeight || item.ListTroughWeight || [];
        var closedHistory = [];
        var histByType = {};
        for (var i = 0; i < history.length; i++) {
            var tw = history[i];
            var tNo = tw.troughType != null ? tw.troughType : tw.TroughType;
            var tW = tw.vehicleTroughWeight != null ? tw.vehicleTroughWeight : tw.VehicleTroughWeight;
            var twId = tw.id != null ? tw.id : (tw.Id != null ? tw.Id : 0);
            if (tNo == null || tW == null) continue;
            if (!isValidTroughNo(tNo)) continue;
            var key = String(tNo);
            var prev = histByType[key];
            // 1 dòng / máng — giữ Id mới nhất + đếm số lần đã ngắt tại máng đó
            if (!prev) {
                histByType[key] = { id: twId || 0, troughType: tNo, vehicleTroughWeight: tW, visitCount: 1 };
            } else {
                prev.visitCount = (prev.visitCount || 1) + 1;
                if (twId && (!prev.id || twId > prev.id)) {
                    prev.id = twId;
                    prev.vehicleTroughWeight = tW;
                }
            }
        }
        Object.keys(histByType).forEach(function (k) { closedHistory.push(histByType[k]); });
        closedHistory.sort(function (a, b) { return (b.id || 0) - (a.id || 0); });
        var showCurrent = !isProcessed || closedHistory.length === 0;
        var rawTrough = item.troughType != null ? item.troughType : item.TroughType;
        var curTrough = isValidTroughNo(rawTrough) ? parseInt(rawTrough, 10) : null;
        var statusOptsJson = isProcessed ? jsonStringProcessed : jsonString2;
        // Hiện đúng trạng thái DB (Blank sau chọn máng, Đã gọi sau loa, …)
        var statusLabel = item.vehicleTroughStatusName
            || item.VehicleTroughStatusName
            || (isProcessed ? 'Hoàn thành' : 'Blank');
        if (!isProcessed && (item.vehicleTroughStatus == 3 || item.VehicleTroughStatus == 3)) {
            statusLabel = 'Blank';
        }
        var statusCellHtml = function (withDropdown) {
            if (!withDropdown) return '<td><span class="text-muted" style="font-size:12px">Đã qua</span></td>';
            return `<td>
            <div class="status-dropdown">
                <button class="dropdown-toggle" data-options='${statusOptsJson}'>
                    ${statusLabel}
                </button>
            </div>
        </td>`;
        };
        var statusDropdownPlaced = false;

        if (showCurrent) {
            var troughLabel = troughLabelText(curTrough);
            // Dropdown đầu (current): không gắn icon Edit — chỉ lịch sử mới có Edit
            var html_input = ` <div class="status-dropdown">
                <button class="dropdown-toggle ${isProcessed ? "disabled" : ""}"
                        data-type="1"
                        data-options='${jsonString}'
                        ${isProcessed ? "disabled" : ""}>
                  ${troughLabel}
                </button>
            </div>`;
            var html_div = ` <div class="status-dropdown"> <p style="font-size:13px!important">${troughLabel === 'Chọn máng' ? 'Chưa có' : troughLabel}</p></div>`;
            var loaSlot = isProcessed ? '' : _cartcalllist.buildTroughLoaBtnHtml(item.id, audioMang, curTrough);
            statusDropdownPlaced = true;
            html += `
    <tr class="CartoFactory_${item.id}" data-queue="${queue}" data-plate="${item.vehicleNumber || ''}" data-id="${item.id}" data-audio-mang="${audioMang}" data-trough-current="1" data-trough-no="${curTrough != null ? curTrough : ''}">
        <td>${stt}</td>
        <td class="ship-to-party">${firstShipToName(item)}</td>
        <td>${driverCellHtml(item)}</td>
        <td class="em-plate"><a class="btn-detail" data-id="${item.id}" style="cursor:pointer">${item.vehicleNumber}</a></td>
        <td class="load-type-cell">${loadLbl}</td>
        <td class="goods-type-cell">${goodsLbl}</td>
        ${obdReadonlyCell(item)}
        <td class="em-net">${obdNetRounded(item)}</td>
        <td class="td-mang"><div class="mang-with-loa">${isProcessed ? html_div : html_input}<span class="mang-loa-slot">${loaSlot}</span></div></td>
        ${statusCellHtml(true)}
        ${staffCells(item, isProcessed)}
        <td>
            <textarea class="Note" name="Note">${item.note || ""}</textarea>
        </td>
    </tr>`;
        }

        for (var h = 0; h < closedHistory.length; h++) {
            var ht = closedHistory[h].troughType;
            if (!isValidTroughNo(ht)) continue;
            // Giữ lịch sử kể cả khi chọn lại cùng máng ở S1 (xe quay lại lấy cám)
            var histTwId = closedHistory[h].id || '';
            var histVisits = closedHistory[h].visitCount || 1;
            var plateNo = item.vehicleNumber || item.VehicleNumber || '';
            var hLabelHtml = troughHistLabelHtml(ht, histVisits, plateNo);
            // S2: không hiện loa — user gọi lại từ droplist S1
            var placeStatusHere = !statusDropdownPlaced;
            if (placeStatusHere) statusDropdownPlaced = true;
            // Có S1: 4 cột để trống. Đã xử lý (không S1): dòng lịch sử đầu mang dữ liệu 4 cột
            var histCarryInfo = !showCurrent && placeStatusHere;
            var histPlateCell = histCarryInfo
                ? '<td class="em-plate"><a class="btn-detail" data-id="' + item.id + '" style="cursor:pointer">' + (item.vehicleNumber || '') + '</a></td>'
                : '<td class="em-plate"></td>';
            var histLoadCell = histCarryInfo ? '<td class="load-type-cell">' + loadLbl + '</td>' : '<td class="load-type-cell"></td>';
            var histGoodsCell = histCarryInfo ? '<td class="goods-type-cell">' + goodsLbl + '</td>' : '<td class="goods-type-cell"></td>';
            var histObdCell = histCarryInfo ? obdReadonlyCell(item) : '<td class="car-call-obd obd-col"></td>';
            html += `
    <tr class="CartoFactory_${item.id}" data-queue="${queue}" data-plate="${plateNo}" data-id="${item.id}" data-audio-mang="${audioMang}" data-trough-closed="1" data-trough-no="${ht}" data-hist-id="${histTwId}" data-hist-visits="${histVisits}">
        <td>${stt}</td>
        <td class="ship-to-party">${firstShipToName(item)}</td>
        <td>${driverCellHtml(item)}</td>
        ${histPlateCell}
        ${histLoadCell}
        ${histGoodsCell}
        ${histObdCell}
        <td class="em-net">${obdNetRounded(item)}</td>
        <td class="td-mang"><div class="mang-with-loa"><div class="status-dropdown">${hLabelHtml}</div><span class="mang-loa-slot"></span></div></td>
        ${statusCellHtml(placeStatusHere)}
        ${staffCells(item, isProcessed)}
        <td>
            <textarea class="Note" name="Note">${item.note || ""}</textarea>
        </td>
    </tr>`;
        }
        return html;
    }
    //function renderRow(item, isProcessed) {
    //    var date = new Date(item.vehicleWeighingTimeComeOut);
    //    let formatted =
    //        String(date.getHours()).padStart(2, '0') + ":" +
    //        String(date.getMinutes()).padStart(2, '0') + " " +
    //        String(date.getDate()).padStart(2, '0') + "/" +
    //        String(date.getMonth() + 1).padStart(2, '0') + "/" +
    //        date.getFullYear();
    //    return `
    //<tr class="CartoFactory_${item.id}" data-queue="${item.recordNumber}">
    //    <td>${item.recordNumber}</td>
    //    <td>${item.customerName}</td>
    //    <td>${item.driverName}</td>
    //    <td><a class="btn-detail"
    //                       data-id="${item.id}" style="cursor:pointer">${item.vehicleNumber}</a></td>
    //    <td>${formatted || ""}</td>
    //    <td>
    //        <div class="status-dropdown">
    //            <button class="dropdown-toggle ${isProcessed ? "disabled" : ""}"
    //                    data-type="1"
    //                    data-options='${jsonString}'
    //                    ${isProcessed ? "disabled" : ""}>
    //                ${item.troughTypeName || ""}
    //            </button>
    //        </div>
    //    </td>
    //  <td>
    //    <input type="text"
    //           class="input-form weight"
    //           value="${item.vehicleTroughWeight > 0 ? item.vehicleTroughWeight : ""}"
    //           placeholder="Vui lòng nhập"
    //           ${isProcessed ? "disabled" : ""} />
    //</td>
    //    <td>
    //        <div class="status-dropdown">
    //            <button class="dropdown-toggle"
    //                    data-options='${jsonString2}'>
    //                ${item.vehicleTroughStatusName || ""}
    //            </button>
    //        </div>
    //    </td>
    //</tr>`;
    //}
    function renderRow_Bo_luot(item, isProcessed) {
        var sttBo = (item.loadingOrder != null && Number(item.loadingOrder) > 0) ? item.loadingOrder : (item.displayStt != null ? item.displayStt : item.recordNumber);
        return `
    <tr class="CartoFactory_${item.id}" data-queue="${(item.loadingOrder != null && Number(item.loadingOrder) > 0) ? item.loadingOrder : item.recordNumber}" style="background: antiquewhite;">
        <td>${sttBo}</td>
        <td class="ship-to-party">${firstShipToName(item)}</td>
        <td>${driverCellHtml(item)}</td>
        <td class="em-plate"><a class="btn-detail" data-id="${item.id}" style="cursor:pointer">${item.vehicleNumber}</a></td>
        <td class="load-type-cell">${loadTypeLabel(item)}</td>
        <td class="goods-type-cell">${goodsTypeLabel(item)}</td>
        ${obdReadonlyCell(item)}
        <td class="em-net">${obdNetRounded(item)}</td>
        <td class="td-mang">
            <div class="status-dropdown">
                <button class="dropdown-toggle ${isProcessed ? "disabled" : ""}"
                        data-type="1"
                        data-options='${jsonString}'
                        ${isProcessed ? "disabled" : ""}>
                    ${item.troughTypeName || ""}
                </button>
            </div>
        </td>
        <td>
            <div class="status-dropdown">
                <button class="dropdown-toggle"
                        data-options='${jsonString2}'>
                    ${item.vehicleTroughStatusName || ""}
                </button>
            </div>
        </td>
        ${staffCells(item, isProcessed)}
        <td><textarea class="Note" name="Note">${item.note || ""}</textarea></td>
    </tr>`;
    }



    // Hàm sắp xếp lại tbody theo QueueNumber tăng dần
    function sortTable_Da_SL() {
        const tbody = document.getElementById("dataBody-1");
        if (!tbody) return;
        const rows = Array.from(tbody.querySelectorAll("tr"));
        // Bug 45: không còn cột giờ cân — sort theo TT Đăng tài (data-queue)
        rows.sort((a, b) => {
            const qa = parseInt(a.getAttribute('data-queue'), 10) || 0;
            const qb = parseInt(b.getAttribute('data-queue'), 10) || 0;
            return qa - qb;
        });
        tbody.innerHTML = "";
        rows.forEach(r => tbody.appendChild(r));
    }
    function sortTable() {
        // Cố định vị trí row — không reorder sau update (tránh nhảy/giật)
    }
    /**
     * Thay cụm row của 1 xe tại đúng vị trí cũ — không append cuối / không sort lại cả bảng.
     */
    function replaceVehicleRowsInPlace(item, isProcessed, renderFn) {
        var vid = item && (item.id != null ? item.id : item.Id);
        var tbody = document.getElementById(isProcessed ? 'dataBody-1' : 'dataBody-0');
        var tableId = isProcessed ? 'ListCarCall-1' : 'ListCarCall-0';
        if (!tbody || vid == null) return;
        var render = renderFn || function (it) { return renderRow(it, !!isProcessed); };
        var $old = $(tbody).children('tr.CartoFactory_' + vid);
        var temp = document.createElement('tbody');
        temp.innerHTML = render(item);
        var newRows = Array.from(temp.querySelectorAll('tr'));
        if (!newRows.length) {
            $old.remove();
        } else if ($old.length) {
            var ref = $old.get(0);
            newRows.forEach(function (nr) {
                tbody.insertBefore(nr, ref);
            });
            $old.remove();
        } else {
            newRows.forEach(function (nr) {
                tbody.appendChild(nr);
            });
        }
        _cartcalllist.autoRowspanWithCondition(tableId, CAR_CALL_ROWSPAN_COLS, CAR_CALL_COMPARE_COLS);
        requestAnimationFrame(function () {
            _cartcalllist.initMangStatus();
        });
    }

    // Nhận data mới từ server
    connection.off("ListCarCall_Da_SL");
    connection.on("ListCarCall_Da_SL", function (item) {
        // Rời bảng chờ → đã xử lý: bỏ khỏi body-0, thêm body-1 (cuối) — không đụng thứ tự chờ
        $('#dataBody-0').find('.CartoFactory_' + item.id).remove();
        replaceVehicleRowsInPlace(item, true);
    });
    connection.off("ListCarCall_Bo_LUOT");
    connection.on("ListCarCall_Bo_LUOT", function (item) {
        $('#dataBody-0').find('.CartoFactory_' + item.id).remove();
        replaceVehicleRowsInPlace(item, true, function (it) { return renderRow_Bo_luot(it, true); });
    });
    // Nhận data từ server (SignalR) — chỉ giữ máng mới nhất; máng cũ nhả ngay
    connection.off("UpdateMangStatus");
    connection.on("UpdateMangStatus", function (oldMangId, newMangId, carId) {
        const $currentRows = $(".CartoFactory_" + carId).filter('[data-trough-current="1"]');
        const $rows = $currentRows.length ? $currentRows : $(".CartoFactory_" + carId).has("button[data-type='1']");
        if ($rows.length) {
            var validNew = isValidTroughNo(newMangId);
            var label = validNew
                ? (parseInt(newMangId, 10) === 9 ? 'Hàng xá' : ('Máng ' + parseInt(newMangId, 10)))
                : 'Chọn máng';
            // Nhả máng (Chọn máng): clear S1 ngay → droplist xe khác hết xám máng đó
            $rows.attr('data-trough-no', validNew ? String(parseInt(newMangId, 10)) : '');
            $rows.find(".dropdown-toggle[data-type='1']").text(label);
            $rows.each(function () {
                _cartcalllist.syncTroughLoa($(this), validNew ? newMangId : null);
            });
        }
        _cartcalllist.initMangStatus();
    });



    connection.off("ListCarCall");
    connection.on("ListCarCall", function (item) {
        // Cập nhật tại chỗ — không nhảy vị trí row
        replaceVehicleRowsInPlace(item, false);
    });

    // B4 Đã cân vào → B5 Chưa xử lý: append realtime (không F5)
    connection.off("ListWeighedInput_Da_SL");
    connection.on("ListWeighedInput_Da_SL", function (item) {
        replaceVehicleRowsInPlace(item, false);
    });
    connection.off("ListWeighedInput");
    connection.on("ListWeighedInput", function (item) {
        $('#dataBody-0').find('.CartoFactory_' + item.id).remove();

    });
    connection.off("ListVehicles_Da_SL");
    connection.on("ListVehicles_Da_SL", function (item) {
        $('.CartoFactory_' + item.id).remove();
    });
    connection.off("ListVehicles");
    connection.on("ListVehicles", function (item) {
        const tbody = document.getElementById("dataBody-1");
        tbody.insertAdjacentHTML("beforeend", renderRow(item, true));
        sortTable_Da_SL(); // sắp xếp lại ngay khi thêm
        _cartcalllist.autoRowspanWithCondition("ListCarCall-1", CAR_CALL_ROWSPAN_COLS, CAR_CALL_COMPARE_COLS);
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
    $(document).on('click', '.check-troughWeight', function (e) {
        var element = $(this);
        var TroughWeightId = element.closest('tr').find('input.TroughWeightId').val();
        var weight_TroughWeightId = element.closest('td').find('input.weight').val();
        _cartcalllist.UpdateTroughWeight(TroughWeightId, weight_TroughWeightId);
    });
    $(document).on('click', '.cancel-troughWeight', function (e) {
        var element = $(this);
        var TroughWeightId = element.closest('tr').find('input.TroughWeightId').val();
        _cartcalllist.CancelTroughWeight(TroughWeightId, element);
    });
    $(document).on('change', '.CartoFactory_TroughWeight', function () {
        var element = $(this);
        element.addClass('weight');

        // Gọi ajax hoặc function bạn cần
    });
    function saveCarCallText(id, type, note) {
        $.ajax({
            url: "/Car/UpdateStatus",
            type: "post",
            data: { id: id, status: 0, type: type, weight: 0, Note: note },
            success: function (result) {
                if (result.status == 0) _msgalert.success(result.msg);
                else _msgalert.error(result.msg);
            },
            error: function () { _msgalert.error("Lỗi kết nối"); }
        });
    }
    $(document).on('blur', '#dataBody-0 .CheckerName', function () {
        var $row = $(this).closest('tr');
        var match = ($row.attr('class') || '').match(/CartoFactory_(\d+)/);
        if (!match) return;
        saveCarCallText(match[1], 16, $(this).val());
    });
    $(document).on('blur', '#dataBody-0 .ForkliftName', function () {
        var $row = $(this).closest('tr');
        var match = ($row.attr('class') || '').match(/CartoFactory_(\d+)/);
        if (!match) return;
        saveCarCallText(match[1], 17, $(this).val());
    });
    $(document).on('blur', '#dataBody-0 .Note, #dataBody-1 .Note', function () {
        var $textarea = $(this);
        var note = $textarea.val();
        var $row = $textarea.closest('tr');
        var classList = $row.attr('class') || '';
        var match = classList.match(/CartoFactory_(\d+)/);
        if (!match) return;
        var id = match[1];
        $.ajax({
            url: "/Car/UpdateStatus",
            type: "post",
            data: { id: id, status: 0, type: 13, weight: 0, Note: note },
            success: function (result) {
                if (result.status == 0) {
                    _msgalert.success(result.msg);
                } else {
                    _msgalert.error(result.msg);
                }
            },
            error: function () {
                _msgalert.error("Lỗi kết nối");
            }
        });
    });

    // #22: loa S1 — xếp hàng phát tuần tự (không ngắt clip đang chạy)
    $(document).on('click', '.open-audio-mang', function (e) {
        e.preventDefault();
        e.stopPropagation();
        var $btn = $(this);
        var $row = $btn.closest('tr');
        if ($row.attr('data-trough-closed') === '1') return;
        var plate = ($row.attr('data-plate') || $row.find('.btn-detail').text() || '').trim();
        var troughNo = String($btn.attr('data-trough') || '').trim();
        if (!troughNo) {
            var troughText = $btn.closest('.mang-with-loa').find('[data-type="1"]').text()
                || $btn.closest('.mang-with-loa').find('p').first().text()
                || '';
            troughNo = _cartcalllist.parseTroughNo(troughText) || '';
        }
        var audioMang = ($btn.attr('data-audio-mang') || $row.attr('data-audio-mang') || '').trim();

        if (!plate) {
            _msgalert.error('Không có biển số xe');
            return;
        }
        if (!troughNo) {
            _msgalert.error('Chưa chọn máng');
            return;
        }
        var mangLabel = troughNo === '9' ? 'hàng xá' : ('máng số ' + troughNo);
        var vehicleId = $row.attr('data-id')
            || (($row.attr('class') || '').match(/CartoFactory_(\d+)/) || [])[1]
            || '';
        var isCurrentMang = $row.attr('data-trough-current') === '1' && $row.attr('data-trough-closed') !== '1';
        var map = window.TROUGH_AUDIO_MAP || {};
        var audioTrough = (map[troughNo] || '').trim();

        if (!vehicleId) {
            _msgalert.error('Không xác định được xe');
            return;
        }

        $btn.data('busy', true).prop('disabled', true);
        $.ajax({
            url: '/Car/EnsurePlateAudio',
            type: 'POST',
            data: { id: vehicleId, kind: 'trough' },
            success: function (ensure) {
                $btn.data('busy', false).prop('disabled', false);
                if (!ensure || ensure.status === 2) {
                    _msgalert.error((ensure && ensure.msg) || 'Không kiểm tra được audio máng');
                    return;
                }
                if (!ensure.ok) {
                    _cartcalllist.showRegenButton($row, troughNo);
                    _msgalert.error(ensure.msg || 'Audio máng không khớp biển — đang gen lại');
                    if (ensure.regenerating) {
                        var $regen = $row.find('.regen-audio-mang');
                        if ($regen.length) {
                            $regen.data('busy', 1).prop('disabled', true).addClass('is-loading');
                            _cartcalllist.pollAudioMangReady(parseInt(vehicleId, 10), $row, ensure.previousUrlMang || ensure.previousUrl || '', 0);
                        }
                    }
                    return;
                }
                audioMang = (ensure.audioPathMang || audioMang || '').trim();
                if (!audioMang) {
                    _cartcalllist.showRegenButton($row, troughNo);
                    _msgalert.error('Chưa có audio gọi máng — bấm icon gen lại');
                    return;
                }
                $row.attr('data-audio-mang', audioMang);
                $btn.attr('data-audio-mang', audioMang);
                _cartcalllist.showSpeakerButton($row, audioMang);
                _cartcalllist.enqueueLoaCall({
                    vehicleId: vehicleId,
                    plate: plate,
                    mangLabel: mangLabel,
                    troughNo: troughNo,
                    urls: [audioMang, audioTrough].filter(Boolean),
                    audioMang: audioMang,
                    $btn: $row.find('.open-audio-mang').first(),
                    $row: $row,
                    isCurrentMang: isCurrentMang
                });
            },
            error: function () {
                $btn.data('busy', false).prop('disabled', false);
                _msgalert.error('Lỗi kết nối khi kiểm tra audio máng');
            }
        });
    });

    // Gen lại audio máng khi thiếu / lỗi file
    $(document).on('click', '.regen-audio-mang', function (e) {
        e.preventDefault();
        e.stopPropagation();
        var $btn = $(this);
        if ($btn.prop('disabled') || $btn.data('busy') || $btn.hasClass('is-loading')) return;
        var $row = $btn.closest('tr');
        var id = parseInt($btn.attr('data-id') || $row.attr('data-id') || $row.find('.btn-detail').attr('data-id') || '0', 10);
        if (!id) {
            _msgalert.error('Không xác định được xe');
            return;
        }
        $btn.data('busy', 1).prop('disabled', true).addClass('is-loading').attr('title', 'Đang tải audio…');
        $.ajax({
            url: '/ListCar/RegenerateTroughAudio',
            type: 'POST',
            data: { id: id },
            success: function (res) {
                if (!res || res.status !== 0) {
                    _cartcalllist.clearRegenLoading($btn);
                    _msgalert.error((res && res.msg) || 'Gen lại thất bại');
                    return;
                }
                _msgalert.success(res.msg || 'Đã gửi gen lại audio');
                _cartcalllist.pollAudioMangReady(id, $row, res.previousUrl || '', 0);
            },
            error: function () {
                _cartcalllist.clearRegenLoading($btn);
                _msgalert.error('Lỗi kết nối gen audio');
            }
        });
    });
});
var _cartcalllist = {
    _mangAudioPlayer: null,
    _loaQueue: [],
    _loaQueueBusy: false,
    _loaPlayingJob: null,
    _loaSpeakerSvg: '<svg xmlns="http://www.w3.org/2000/svg" width="22" height="22" viewBox="0 0 24 24" fill="none"><path d="M11 5L6 9H2v6h4l5 4V5z" stroke="#3b8a2f" stroke-width="1.8" stroke-linejoin="round"/><path d="M15.5 8.5a5 5 0 0 1 0 7M18 6a8 8 0 0 1 0 12" stroke="#3b8a2f" stroke-width="1.8" stroke-linecap="round"/></svg>',
    _loaRegenSvg: '<svg xmlns="http://www.w3.org/2000/svg" width="22" height="22" viewBox="0 0 24 24" fill="none"><path d="M3.5 12a8.5 8.5 0 0 1 14.7-5.8M20.5 12a8.5 8.5 0 0 1-14.7 5.8" stroke="#B54708" stroke-width="1.8" stroke-linecap="round"/><path d="M18.2 3.5V6.8H14.9M5.8 20.5V17.2H9.1" stroke="#B54708" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"/></svg>',
    /** Xếp hàng gọi loa S1 — bấm trước phát trước, không ngắt clip đang chạy. */
    enqueueLoaCall: function (job) {
        if (!job || !job.$btn || !job.$btn.length) return;
        var vid = String(job.vehicleId || '');
        if (_cartcalllist._loaPlayingJob && String(_cartcalllist._loaPlayingJob.vehicleId) === vid) {
            _msgalert.success('Đang gọi: ' + job.plate + ' → ' + job.mangLabel);
            return;
        }
        var dup = _cartcalllist._loaQueue.some(function (j) {
            return String(j.vehicleId) === vid;
        });
        if (dup) {
            _msgalert.success('Đã trong hàng chờ: ' + job.plate);
            _cartcalllist.refreshLoaQueueUi();
            return;
        }
        _cartcalllist._loaQueue.push(job);
        if (_cartcalllist._loaQueueBusy || _cartcalllist._loaPlayingJob) {
            _msgalert.success('Đã xếp hàng #' + _cartcalllist._loaQueue.length + ': ' + job.plate + ' → ' + job.mangLabel);
        } else {
            _msgalert.success('Đang gọi: ' + job.plate + ' → ' + job.mangLabel);
        }
        _cartcalllist.refreshLoaQueueUi();
        _cartcalllist.pumpLoaQueue();
    },
    refreshLoaQueueUi: function () {
        $('.open-audio-mang').each(function () {
            var $b = $(this);
            $b.removeClass('is-queued');
            $b.find('.loa-queue-badge').remove();
            if (!$b.hasClass('is-playing')) $b.attr('title', $b.attr('data-title-base') || $b.attr('title') || 'Gọi loa');
        });
        _cartcalllist._loaQueue.forEach(function (job, idx) {
            if (!job.$btn || !job.$btn.length) return;
            if (!job.$btn.attr('data-title-base')) {
                job.$btn.attr('data-title-base', job.$btn.attr('title') || 'Gọi loa');
            }
            job.$btn.addClass('is-queued');
            job.$btn.append('<span class="loa-queue-badge" title="Thứ tự chờ">' + (idx + 1) + '</span>');
            job.$btn.attr('title', 'Chờ #' + (idx + 1) + ': ' + job.plate);
        });
        if (_cartcalllist._loaPlayingJob && _cartcalllist._loaPlayingJob.$btn && _cartcalllist._loaPlayingJob.$btn.length) {
            var $p = _cartcalllist._loaPlayingJob.$btn;
            $p.addClass('is-playing').removeClass('is-queued');
            $p.find('.loa-queue-badge').remove();
            $p.attr('title', 'Đang gọi: ' + (_cartcalllist._loaPlayingJob.plate || ''));
        }
    },
    pumpLoaQueue: function () {
        if (_cartcalllist._loaQueueBusy) return;
        var job = _cartcalllist._loaQueue.shift();
        if (!job) {
            _cartcalllist._loaPlayingJob = null;
            _cartcalllist.refreshLoaQueueUi();
            return;
        }
        _cartcalllist._loaQueueBusy = true;
        _cartcalllist._loaPlayingJob = job;
        if (job.$btn && job.$btn.length) {
            job.$btn.removeClass('is-queued').addClass('is-playing');
            job.$btn.find('.loa-queue-badge').remove();
        }
        _cartcalllist.refreshLoaQueueUi();
        _cartcalllist.playAudioSequence(job.urls || [], function (ok, errMsg, failedUrl) {
            if (job.$btn && job.$btn.length) job.$btn.removeClass('is-playing');
            _cartcalllist._loaPlayingJob = null;
            _cartcalllist._loaQueueBusy = false;
            _cartcalllist.refreshLoaQueueUi();
            if (ok) {
                if (job.isCurrentMang && job.vehicleId) {
                    _cartcalllist.setVehicleTroughStatus(job.vehicleId, 1, 'Đã gọi');
                }
            } else if (failedUrl && job.audioMang && failedUrl === job.audioMang) {
                _cartcalllist.showRegenButton(job.$row, job.troughNo);
                _msgalert.error(errMsg || 'Không phát được loa');
            }
            _cartcalllist.pumpLoaQueue();
        });
    },
    /** Icon loa/gen cạnh 1 máng (không tạo td). troughNo trống → không hiện. */
    buildTroughLoaBtnHtml: function (id, audioMang, troughNo) {
        var tn = String(troughNo == null ? '' : troughNo).trim();
        if (!tn || tn === '0' || tn === 'null' || tn === 'undefined') return '';
        var url = (audioMang || '').trim();
        if (url) {
            return '<button type="button" class="open-audio-mang" title="Gọi loa máng ' + tn + '" data-trough="' + tn + '" data-audio-mang="' + url.replace(/"/g, '&quot;') + '">' + _cartcalllist._loaSpeakerSvg + '</button>';
        }
        return '<button type="button" class="regen-audio-mang" title="Chưa có audio — gen lại" data-id="' + id + '" data-trough="' + tn + '">' + _cartcalllist._loaRegenSvg + '</button>';
    },
    /** Sau khi chọn máng: gắn / cập nhật loa trong .mang-loa-slot của row S1 (không gắn S2). */
    syncTroughLoa: function ($row, troughNo) {
        if (!$row || !$row.length) return;
        if ($row.attr('data-trough-closed') === '1') {
            $row.find('.mang-loa-slot').empty();
            return;
        }
        var id = $row.attr('data-id') || $row.find('.btn-detail').attr('data-id') || '';
        var audioMang = ($row.attr('data-audio-mang') || '').trim();
        var $slot = $row.find('.mang-loa-slot').first();
        if (!$slot.length) {
            var $wrap = $row.find('.mang-with-loa').first();
            if (!$wrap.length) {
                var $td = $row.find('td.td-mang').first();
                if (!$td.length) $td = $row.children('td').eq(7);
                $td.contents().wrapAll('<div class="mang-with-loa"></div>');
                $wrap = $td.find('.mang-with-loa').first();
            }
            $wrap.append('<span class="mang-loa-slot"></span>');
            $slot = $wrap.find('.mang-loa-slot').first();
        }
        $slot.html(_cartcalllist.buildTroughLoaBtnHtml(id, audioMang, troughNo));
    },
    showRegenButton: function ($row, troughNo) {
        if (!$row || !$row.length) return;
        var id = $row.attr('data-id') || $row.find('.btn-detail').attr('data-id') || '';
        $row.attr('data-audio-mang', '');
        var tn = troughNo;
        if (tn == null || tn === '') {
            tn = $row.find('.open-audio-mang, .regen-audio-mang').first().attr('data-trough') || '';
        }
        // Cập nhật mọi slot loa của cùng xe (multi-row rowspan)
        var vid = id;
        var $targets = vid ? $('.CartoFactory_' + vid) : $row;
        $targets.each(function () {
            var $r = $(this);
            var slotTn = tn || $r.find('.open-audio-mang, .regen-audio-mang').attr('data-trough')
                || _cartcalllist.parseTroughNo($r.find('[data-type="1"]').text())
                || _cartcalllist.parseTroughNo($r.find('td.td-mang p').first().text());
            if (slotTn) {
                $r.find('.mang-loa-slot').html(_cartcalllist.buildTroughLoaBtnHtml(id, '', slotTn));
            }
        });
    },
    showSpeakerButton: function ($row, audioMang) {
        if (!$row || !$row.length) return;
        var id = $row.attr('data-id') || $row.find('.btn-detail').attr('data-id') || '';
        var url = (audioMang || '').trim();
        $row.attr('data-audio-mang', url);
        var $targets = id ? $('.CartoFactory_' + id) : $row;
        $targets.attr('data-audio-mang', url).each(function () {
            var $r = $(this);
            var tn = $r.find('.open-audio-mang, .regen-audio-mang').attr('data-trough')
                || _cartcalllist.parseTroughNo($r.find('[data-type="1"]').text())
                || _cartcalllist.parseTroughNo($r.find('td.td-mang p').first().text());
            if (tn) {
                $r.find('.mang-loa-slot').html(_cartcalllist.buildTroughLoaBtnHtml(id, url, tn));
            }
        });
    },
    clearRegenLoading: function ($btn) {
        if (!$btn || !$btn.length) return;
        $btn.data('busy', 0).prop('disabled', false)
            .removeClass('is-loading')
            .css('opacity', 1)
            .attr('title', 'Chưa có audio — gen lại');
    },
    pollAudioMangReady: function (id, $row, previousUrl, attempt) {
        var maxAttempts = 20; // ~60s
        if (attempt >= maxAttempts) {
            // Xe có thể nhiều dòng (rowspan) — clear hết nút gen của vehicle
            var $btns = id
                ? $('.CartoFactory_' + id).find('.regen-audio-mang')
                : $row.find('.regen-audio-mang');
            _cartcalllist.clearRegenLoading($btns);
            _msgalert.error('Hết thời gian chờ audio — thử gen lại sau');
            return;
        }
        setTimeout(function () {
            $.ajax({
                url: '/ListCar/GetAudioMangStatus',
                type: 'GET',
                data: { id: id, previousUrl: previousUrl || '' },
                success: function (res) {
                    if (res && res.ready && res.audioPathMang) {
                        _cartcalllist.showSpeakerButton($row, res.audioPathMang);
                        _msgalert.success('Audio máng đã sẵn sàng');
                        return;
                    }
                    _cartcalllist.pollAudioMangReady(id, $row, previousUrl, attempt + 1);
                },
                error: function () {
                    _cartcalllist.pollAudioMangReady(id, $row, previousUrl, attempt + 1);
                }
            });
        }, 3000);
    },
    /** Phát tuần tự danh sách URL (Bug 22: biển → số máng). done(ok, errMsg, failedUrl) — gọi 1 lần. */
    playAudioSequence: function (urls, done) {
        var list = (urls || []).map(function (u) { return (u || '').trim(); }).filter(Boolean);
        if (!list.length) {
            if (done) done(false, 'Không có file audio', null);
            return;
        }
        try {
            if (_cartcalllist._mangAudioPlayer) {
                var prev = _cartcalllist._mangAudioPlayer;
                prev.onerror = null;
                prev.onended = null;
                prev.onabort = null;
                try { prev.pause(); } catch (e1) { }
                try { prev.removeAttribute('src'); prev.load(); } catch (e2) {
                    try { prev.src = ''; } catch (e3) { }
                }
                _cartcalllist._mangAudioPlayer = null;
            }
        } catch (e) { }

        var i = 0;
        var settled = false;
        var finish = function (ok, msg, failedUrl) {
            if (settled) return;
            settled = true;
            if (done) done(ok, msg, failedUrl);
        };
        var playNext = function () {
            if (settled) return;
            if (i >= list.length) {
                finish(true);
                return;
            }
            var url = list[i++];
            var audio = new Audio();
            _cartcalllist._mangAudioPlayer = audio;
            audio.onended = function () {
                if (_cartcalllist._mangAudioPlayer !== audio) return;
                playNext();
            };
            audio.onerror = function () {
                // Bỏ qua khi đã chuyển clip / đã clear player (src rỗng hay abort dễ kích hoạt onerror giả)
                if (settled) return;
                if (_cartcalllist._mangAudioPlayer !== audio) return;
                var code = (audio.error && audio.error.code) || 0;
                if (!audio.src || code === 1) return; // 1 = MEDIA_ERR_ABORTED
                finish(false, 'Lỗi phát audio: ' + url, url);
            };
            audio.src = url;
            var p = audio.play();
            if (p && typeof p.catch === 'function') {
                p.catch(function (err) {
                    if (settled) return;
                    if (_cartcalllist._mangAudioPlayer !== audio) return;
                    // Đổi sang clip sau / click lại → AbortError, không phải lỗi thật
                    if (err && (err.name === 'AbortError' || err.name === 'NotAllowedError')) {
                        if (err.name === 'NotAllowedError') {
                            finish(false, 'Trình duyệt chặn phát audio', url);
                        }
                        return;
                    }
                    finish(false, 'Lỗi phát audio: ' + url, url);
                });
            }
        };
        playNext();
    },
    // ✅ Hàm đồng bộ máng khi vừa load trang hoặc reload data
    // ✅ Đồng bộ trạng thái máng khi load trang hoặc reload data
    // #18: parse số máng từ text nút / nhãn (Hàng xá = 9)
    /** Cập nhật cột Trạng thái (Blank / Đã gọi / …) + sync UI row current. */
    setVehicleTroughStatus: function (vehicleId, statusValue, statusName) {
        if (!vehicleId && vehicleId !== 0) return;
        var $statusBtn = $('#dataBody-0 tr.CartoFactory_' + vehicleId + '[data-trough-current="1"]')
            .find('button.dropdown-toggle')
            .not('[data-type="1"]')
            .not('.js-hist-mang-btn')
            .first();
        // Đã Đã gọi rồi → chỉ sync UI, không gọi API (tránh alert “không thay đổi”)
        if (statusName && $statusBtn.length && $.trim($statusBtn.text()) === statusName) {
            requestAnimationFrame(function () {
                _cartcalllist.initMangStatus();
            });
            return;
        }
        $.ajax({
            url: '/Car/UpdateStatus',
            type: 'post',
            data: { id: vehicleId, status: statusValue, type: 6, weight: 0 },
            success: function (result) {
                if (!result || result.status != 0) {
                    if (result && result.msg) _msgalert.error(result.msg);
                    return;
                }
                if ($statusBtn.length && statusName) $statusBtn.text(statusName);
                requestAnimationFrame(function () {
                    _cartcalllist.initMangStatus();
                });
            },
            error: function () {
                _msgalert.error('Không cập nhật được trạng thái sau khi gọi loa');
            }
        });
    },
    parseTroughNo: function (text) {
        var t = (text || '').replace(/\s+/g, ' ').trim();
        if (!t) return null;
        // Chỉ nhận nhãn máng thật — không bắt số lung tung (STT, biển số, …)
        if (/hàng\s*xá/i.test(t)) return '9';
        var m = t.match(/^máng\s*([1-9])$/i) || t.match(/\bmáng\s*([1-9])\b/i);
        if (m) return m[1];
        if (/^[1-9]$/.test(t)) return t;
        return null;
    },
    /** Chỉ lấy số máng từ data-trough-no hợp lệ trên row. */
    rowTroughNo: function ($tr) {
        if (!$tr || !$tr.length) return null;
        var raw = ($tr.attr('data-trough-no') || '').trim();
        if (_cartcalllist.isValidTroughNo(raw)) return String(parseInt(raw, 10));
        return null;
    },
    isValidTroughNo: function (troughNo) {
        if (troughNo == null || troughNo === '') return false;
        var n = parseInt(troughNo, 10);
        return !isNaN(n) && n >= 1 && n <= 9;
    },
    isActiveTroughStatus: function (trangThai) {
        // Header 1–9: chỉ hiện “Đang xử lý” khi đã gọi loa (Đã gọi)
        return (trangThai || '').trim() === 'Đã gọi';
    },
    /** Máng S1 của xe khác — S2 lịch sử không chiếm. */
    getSelectedTroughs: function (exceptVehicleId) {
        var info = _cartcalllist.getSelectedTroughsDetailed(exceptVehicleId);
        return info.occupied;
    },
    /**
     * Chỉ lấy S1 (data-trough-current) của xe khác.
     * Không đụng S2 (data-trough-closed) — chọn lại S2 ở droplist S1 là hợp lệ.
     */
    getSelectedTroughsDetailed: function (exceptVehicleId) {
        var occupied = {};
        var by = {};
        $("#dataBody-0 tr[data-trough-current='1']").each(function () {
            var $tr = $(this);
            if ($tr.attr('data-trough-closed') === '1') return;
            var vid = ($tr.attr('data-id') || '').trim();
            if (!vid) {
                var idMatch = (this.className || '').match(/CartoFactory_(\d+)/);
                vid = idMatch ? idMatch[1] : '';
            }
            if (exceptVehicleId && String(vid) === String(exceptVehicleId)) return;
            var troughNo = _cartcalllist.rowTroughNo($tr);
            if (!troughNo) return;
            occupied[troughNo] = true;
            by[troughNo] = { vehicleId: vid, plate: ($tr.attr('data-plate') || '').trim() };
        });
        return { occupied: occupied, by: by };
    },
    /** Dropdown S1: chỉ khóa máng S1 xe khác — S2 của chính xe luôn chọn lại được. */
    getSelectedTroughsForDropdown: function (vehicleId) {
        return _cartcalllist.getSelectedTroughsDetailed(vehicleId);
    },
    /** Header 1–9: chỉ Đã gọi → Đang xử lý (+ biển số). */
    getOccupiedTroughs: function (exceptVehicleId) {
        var occupied = {};
        $("#dataBody-0 tr[data-trough-current='1']").each(function () {
            var $tr = $(this);
            if ($tr.attr('data-trough-closed') === '1') return;
            var vid = ($tr.attr('data-id') || '').trim();
            if (!vid) {
                var idMatch = (this.className || '').match(/CartoFactory_(\d+)/);
                vid = idMatch ? idMatch[1] : '';
            }
            if (exceptVehicleId && vid === String(exceptVehicleId)) return;
            var trangThai = $tr.find(".dropdown-toggle").not("[data-type='1']").not(".js-hist-mang-btn").first().text().trim();
            if (!_cartcalllist.isActiveTroughStatus(trangThai)) return;
            var troughNo = _cartcalllist.rowTroughNo($tr);
            if (!troughNo) return;
            occupied[troughNo] = {
                plate: ($tr.attr('data-plate') || '').trim(),
                vehicleId: vid
            };
        });
        return occupied;
    },
    initMangStatus: function () {
        var occupied = _cartcalllist.getOccupiedTroughs(null);
        for (let mangIndex = 1; mangIndex <= 9; mangIndex++) {
            var info = occupied[String(mangIndex)];
            if (info) {
                _cartcalllist.updateMangStatus(mangIndex, "Đang xử lý", info.plate || '');
            } else {
                _cartcalllist.updateMangStatus(mangIndex, "Trống", '');
            }
        }
    },

    updateMangStatus: function (mangIndex, statusText, plate) {
        const $input = $("#input" + mangIndex);
        const $bay = $("#bay" + mangIndex);
        const isEmpty = statusText === "Trống";
        const plateText = (!isEmpty && plate) ? String(plate).trim() : '';

        if ($input.length) {
            $input.val(statusText);
            if (isEmpty) {
                $input.removeClass("processing").addClass("empty");
            } else {
                $input.removeClass("empty").addClass("processing");
            }
        }
        if ($bay.length) {
            $bay.toggleClass("is-busy", !isEmpty).toggleClass("is-empty", isEmpty);
            $bay.find(".bay-card__status").text(statusText);
            $bay.find(".bay-card__plate").text(plateText).attr('title', plateText || '');
        }
    },
    init: function () {
        _cartcalllist.ListCartoFactory();
        _cartcalllist.ListCartoFactory_Da_SL();
    },
    ListCartoFactory: function () {
        var model = {
            VehicleNumber: $('#input_chua_xu_ly').val() != undefined && $('#input_chua_xu_ly').val() != "" ? $('#input_chua_xu_ly').val().trim() : "",
            PhoneNumber: $('#input_chua_xu_ly').val() != undefined && $('#input_chua_xu_ly').val() != "" ? $('#input_chua_xu_ly').val().trim() : "",
            VehicleStatus: 0,
            LoadType: null,
            VehicleWeighingType: 0,
            VehicleTroughStatus: null,
            TroughType: null,
            VehicleWeighingStatus: null,
            LoadingStatus: 0,
            VehicleWeighedstatus: 0,
            type: 0,
        }
        $.ajax({
            url: "/ListCar/ListCarCallView",
            type: "post",
            data: { SearchModel: model },
            success: function (result) {
                $('#imgLoading').hide();
                $('#data_chua_xu_ly').html(result);
                _cartcalllist.initMangStatus();
            },
            error: function (XMLHttpRequest, textStatus, errorThrown) {
                console.log("Status: " + textStatus);
            }
        });
    },
    ListCartoFactory_Da_SL: function () {

        var model = {
            VehicleNumber: $('#input_da_xu_ly').val() != undefined && $('#input_da_xu_ly').val() != "" ? $('#input_da_xu_ly').val().trim() : "",
            PhoneNumber: $('#input_da_xu_ly').val() != undefined && $('#input_da_xu_ly').val() != "" ? $('#input_da_xu_ly').val().trim() : "",
            VehicleStatus: 0,
            LoadType: null,
            VehicleWeighingType: 0,
            VehicleTroughStatus: "0,4",
            TroughType: null,
            VehicleWeighingStatus: null,
            LoadingStatus: 0,
            VehicleWeighedstatus: 0,
            type: 1,
        }
        $.ajax({
            url: "/ListCar/ListCarCallView",
            type: "post",
            data: { SearchModel: model },
            success: function (result) {
                $('#imgLoading').hide();
                $('#data_da_xu_ly').html(result);
                _cartcalllist.initMangStatus();
            },
            error: function (XMLHttpRequest, textStatus, errorThrown) {
                console.log("Status: " + textStatus);
            }
        });
    },
    UpdateStatus: async function (id, status, type, weight) {
        var status_type = 1
        $.ajax({
            url: "/Car/UpdateStatus",
            type: "post",
            data: { id: id, status: status, type: type, weight: weight },
            success: function (result) {
                status_type = result.status;
                if (result.status == 0) {
                    _msgalert.success(result.msg);

                    // ✅ chỉ remove row nếu cập nhật thành công
                    if (type == 6) {
                        if (parseInt(status) == 0) {
                            $('#dataBody-0').find('.CartoFactory_' + id).remove();
                        } else {
                            $('#dataBody-1').find('.CartoFactory_' + id).remove();
                        }
                    }

                    // 🔥 Sau khi update → reload lại dữ liệu cả 2 bảng
                    _cartcalllist.ListCartoFactory();
                    _cartcalllist.ListCartoFactory_Da_SL();

                } else {
                    _msgalert.error(result.msg);
                }

            },
            error: function (XMLHttpRequest, textStatus, errorThrown) {
                console.log("Status: " + textStatus);
            }

        });
        return await status_type;
    },
    autoRowspanWithCondition: function (tableId, colIndexes, compareCols) {
        const table = document.getElementById(tableId);
        if (!table) return;

        const rows = Array.from(table.querySelectorAll("tbody tr"));

        rows.forEach(row => {
            colIndexes.forEach(colIndex => {
                if (row.cells[colIndex]) {
                    row.cells[colIndex].style.display = "";
                    row.cells[colIndex].rowSpan = 1;
                }
            });
        });

        // Gộp theo data-id xe (S1 + S2 lịch sử) — không phụ thuộc text ô
        // (S2 để trống Biển số/Nhóm/Phân loại/OBD vẫn rowspan đúng với S1)
        colIndexes.forEach(colIndex => {
            let prevCell = null;
            let prevId = "";
            let span = 1;

            rows.forEach(row => {
                const cell = row.cells[colIndex];
                if (!cell) return;

                const vid = (row.getAttribute("data-id") || "").trim();
                if (vid && vid === prevId && prevCell != null) {
                    span++;
                    prevCell.rowSpan = span;
                    cell.style.display = "none";
                } else {
                    prevId = vid;
                    prevCell = cell;
                    span = 1;
                }
            });
        });
    },
    UpdateTroughWeight: function (id, weight_TroughWeightId) {

        $.ajax({
            url: "/Car/UpdateTroughWeight",
            type: "post",
            data: { id: id, VehicleTroughWeight: weight_TroughWeightId },
            success: function (result) {
                if (result.status == 0) {
                    _msgalert.success(result.msg);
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

        $.ajax({
            url: "/Car/CancelTroughWeight",
            type: "post",
            data: { id: id },
            success: function (result) {
                if (result.status == 0) {
                    element.closest('td').find('input.weight').val(result.data);
                    element.closest('td').find('input.weight').removeClass("weight");
                    _msgalert.success(result.msg);
                } else {
                    _msgalert.error(result.msg);
                }
            },
            error: function (XMLHttpRequest, textStatus, errorThrown) {
                console.log("Status: " + textStatus);
            }
        });
    },

}