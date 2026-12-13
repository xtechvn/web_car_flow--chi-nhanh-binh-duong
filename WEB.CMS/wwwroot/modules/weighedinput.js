$(document).ready(function () {
    if (window._obdToken) {
        _obdToken.bindEvents();
        // Cập nhật Net/Check/Ship-to tại chỗ — giữ focus ô OBD (Tab/Enter) như B2
        _obdToken.onChanged = function ($wrap) {
            if (!$wrap || !$wrap.length) {
                _Weighed_Input.ListWeighedInput();
                return;
            }
            var $row = $wrap.closest('tr');
            if (!$row.length) return;
            var sum = _obdToken.sumNetWeight($wrap);
            var max = parseFloat($row.attr('data-weight-max')) || 0;
            var check = max - sum;
            $row.attr('data-obd-net', String(sum));
            $row.find('.obd-net-weight-stack, .em-net').first().text(Math.round(sum).toLocaleString('vi-VN'));
            var $check = $row.find('[data-check], .em-check').first();
            if ($check.length) {
                $check.text(Math.round(check).toLocaleString('vi-VN'));
                $check.toggleClass('is-warn', check < 0);
                $check.toggleClass('check-load', true);
            }
            _obdToken.refreshShipTo($wrap);
            var vehicleId = parseInt($wrap.attr('data-vehicle-id'), 10) || 0;
            if (vehicleId) _obdToken.refocusInput(vehicleId, [0, 80, 200]);
        };
        _obdToken.onImported = function () {
            _Weighed_Input.ListWeighedInput();
            _Weighed_Input.ListWeighedInput_Da_SL();
        };
    }
    _Weighed_Input.init();

    $(document).off('click.quickEditSaveB4').on('click.quickEditSaveB4', '.js-quick-edit-save', function (e) {
        e.preventDefault();
        e.stopPropagation();
        if (!$('#Weighed_Input_Chua_SL').length && !$('#Weighed_Input_Da_SL').length) return;
        // Chỉ xử lý khi đang sửa biển số từ B4 (tránh đè handler B2 nếu cùng trang)
        var kind = $('#magnific-popup-small').data('edit-kind');
        if (kind !== 'plate') return;
        _Weighed_Input.SaveVehicleNumber();
    });

    // Chờ xử lý: >5 dòng → nút cạnh title; mặc định thu còn 5 dòng
    $(document).on('click', '.js-wi-pending-toggle', function () {
        var $btn = $(this);
        var $section = $('#wi_pending_section');
        var collapsed = $section.toggleClass('is-wi-rows-collapsed').hasClass('is-wi-rows-collapsed');
        $btn.attr('aria-expanded', collapsed ? 'false' : 'true');
        _Weighed_Input.MarkOverflowRows('pending');
        _Weighed_Input.SyncPendingToggleLabel();
    });

    // Đã xử lý: nút cạnh label — mặc định collapse hết; Xem thêm → expand hết
    $(document).on('click', '.js-wi-processed-toggle', function () {
        var $btn = $(this);
        var $section = $('#wi_processed_section');
        var collapsed = $section.toggleClass('is-processed-collapsed').hasClass('is-processed-collapsed');
        $btn.attr('aria-expanded', collapsed ? 'false' : 'true');
        _Weighed_Input.SyncProcessedToggleLabel();
    });

    // 1 bộ filter dùng chung cho cả Chưa xử lý + Đã xử lý
    var input_weighed_filter = document.getElementById("input_weighed_filter");
    if (input_weighed_filter) {
        input_weighed_filter.addEventListener("keypress", function (event) {
            if (event.key === "Enter") {
                event.preventDefault();
                _Weighed_Input.ApplySharedFilter();
            }
        });
        input_weighed_filter.addEventListener("keyup", function () {
            _Weighed_Input.ApplySharedFilter();
        });
    }
    $(document).on('change', '#goods_filter_shared', function () {
        _Weighed_Input.ApplySharedFilter();
    });
    let $menu = null;
    let $currentBtn = null;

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

            const cls = $active.attr('class').split(/\s+/)
                .filter(c => c !== 'active')[0] || '';
            const $btn = $currentBtn;
            $.ajax({
                url: "/Car/UpdateStatus",
                type: "post",
                data: { id: id_row, status: val_TT, type: 9 },
                success: function (result) {
                    if (result.status == 0) {
                        _msgalert.success(result.msg)
                        $btn
                            .text(text)
                            .removeClass(function (_, old) {
                                return (old.match(/(^|\s)status-\S+/g) || []).join(' ');
                            })
                            .addClass(cls);
                        if (val_TT == 1) {
                            $('#dataBody-1').find('.CartoFactory_' + id_row).remove();
                        } else {
                            $('#dataBody-0').find('.CartoFactory_' + id_row).remove();
                        }
                    } else {
                        _msgalert.error(result.msg)
                    }
                },
                error: function (XMLHttpRequest, textStatus, errorThrown) {
                    console.log("Status: " + textStatus);
                }
            });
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
        .withAutomaticReconnect([ 2000, 5000, 10000])
        .build();
    connection.start()
        .then(() => console.log("✅ SignalR connected"))
        .catch(err => console.error(err));
    if (typeof _inspectionRealtime !== 'undefined') _inspectionRealtime.bind(connection);
    const AllCode = [
        { Description: "Blank", CodeValue: "1" },
        { Description: "Đã cân xong đầu vào", CodeValue: "0" },
        // Add more objects as needed
    ];
    // Create a new array of objects in the desired format
    const options = AllCode.map(allcode => ({
        text: allcode.Description,
        value: allcode.CodeValue
    }));
    const jsonString = JSON.stringify(options);
    // Hàm render row
    function renderRow(item, isProcessed = false) {
        var date = new Date(item.registerDateOnline);
        let formatted = (typeof cmsFmtDateTime === 'function') ? cmsFmtDateTime(date) : (
            String(date.getHours()).padStart(2, '0') + ":" +
            String(date.getMinutes()).padStart(2, '0') + " " +
            String(date.getDate()).padStart(2, '0') + "/" +
            String(date.getMonth() + 1).padStart(2, '0') + "/" +
            date.getFullYear());
        var date2 = new Date(item.vehicleWeighingTimeComeIn);
        let formatted2 = (typeof cmsFmtDateTime === 'function') ? cmsFmtDateTime(date2) : (
            String(date2.getHours()).padStart(2, '0') + ":" +
            String(date2.getMinutes()).padStart(2, '0') + " " +
            String(date2.getDate()).padStart(2, '0') + "/" +
            String(date2.getMonth() + 1).padStart(2, '0') + "/" +
            date2.getFullYear());

        // Realtime row: reload list để đủ SKU/OBD stack (tránh lệch cột)
        return '';
    }

    // Hàm sắp xếp lại tbody theo QueueNumber tăng dần
    function sortTable_Da_SL() {
        const tbody = document.getElementById("dataBody-1");
        const rows = Array.from(tbody.querySelectorAll("tr"));

        rows.sort((a, b) => {
            const timeA = parseDateTime(a.dataset.queue);
            const timeB = parseDateTime(b.dataset.queue);
            return timeA - timeB; // tăng dần
        });

        tbody.innerHTML = "";
        rows.forEach(r => tbody.appendChild(r));
    }
    function sortTable_Da_SL2() {
        const tbody = document.getElementById("dataBody-1");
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
        const rows = Array.from(tbody.querySelectorAll("tr"));

        rows.sort((a, b) => {
            const qa = parseInt(a.getAttribute("data-queue") || 0);
            const qb = parseInt(b.getAttribute("data-queue") || 0);
            return qa - qb;
        });

        tbody.innerHTML = "";
        rows.forEach(r => tbody.appendChild(r));
    }
    function sortTable2() {
        const tbody = document.getElementById("dataBody-0");
        const rows = Array.from(tbody.querySelectorAll("tr"));

        rows.sort((a, b) => {
            const qa = parseInt(a.getAttribute("data-LoadType") || 0);
            const qb = parseInt(b.getAttribute("data-LoadType") || 0);
            return qa - qb;
        });

        tbody.innerHTML = "";
        rows.forEach(r => tbody.appendChild(r));
    }

    // Realtime: reload partial để đủ cột OBD/SKU (tránh lệch cột)
    connection.off("ListWeighedInput_Da_SL");
    connection.on("ListWeighedInput_Da_SL", function () {
        _Weighed_Input.ListWeighedInput_Da_SL();
    });
    connection.off("ListWeighedInput");
    connection.on("ListWeighedInput", function () {
        _Weighed_Input.ListWeighedInput();
    });
    connection.off("ListWeighedInput_GoodsType");
    connection.on("ListWeighedInput_GoodsType", function () {
        _Weighed_Input.ListWeighedInput();
        _Weighed_Input.ListWeighedInput_Da_SL();
    });
    connection.off("ObdListChanged");
    connection.on("ObdListChanged", function () {
        _Weighed_Input.ListWeighedInput();
        _Weighed_Input.ListWeighedInput_Da_SL();
    });
    // B3 Đã vào cân → B4 Chưa xử lý: reload partial realtime (không F5)
    connection.off("ListCallTheScale_Da_SL");
    connection.on("ListCallTheScale_Da_SL", function () {
        _Weighed_Input.ListWeighedInput();
    });
    connection.off("ListCallTheScale_0");
    connection.on("ListCallTheScale_0", function (item) {
        $('.CartoFactory_' + item.id).remove();
    });
    connection.off("ListCallTheScale_1");
    connection.on("ListCallTheScale_1", function (item) {
        $('.CartoFactory_' + item.id).remove();
    });
    connection.off("ListCarCall_Da_SL");
    connection.on("ListCarCall_Da_SL", function (item) {
        $('.CartoFactory_' + item.id).remove();
    });
    connection.off("ListCarCall");
    connection.on("ListCarCall", function () {
        _Weighed_Input.ListWeighedInput_Da_SL();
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
        // "11:33 17/12/2025"
        const [time, date] = str.split(" ");
        const [hour, minute] = time.split(":").map(Number);
        const [day, month, year] = date.split("/").map(Number);

        return new Date(year, month - 1, day, hour, minute).getTime();
    }

    $(document).on('blur', 'input.VehicleWeightIn', function (e) {
        var element = $(this);
        var originalValue = element.attr('data-original') || "";
        var currentValue = element.val();

        if (currentValue === originalValue) {
            return;
        }

        var id = element.attr('data-id');
        var weight_In = currentValue != undefined && currentValue !== "" ? currentValue.replace(/,/g, '') : 0;
        _Weighed_Input.UpdateVehicleWeightIn(id, weight_In, element);
    });

    $(document).on('focus', 'select.goods-type-select', function () {
        $(this).data('prev-goods-type', $(this).val());
    });

    $(document).on('change', 'select.goods-type-select', function () {
        var $sel = $(this);
        var id = parseInt($sel.attr('data-id'), 10);
        var val = $sel.val();
        if (!id || val === '') return;
        // Bug 39: đổi bao/xá chỉ đổi loại hàng — ô Net cân đầu vào giữ nguyên
        _Weighed_Input.UpdateGoodsType(id, val, $sel);
    });

    $(document).on('blur', 'textarea.WI_Note', function () {
        var $ta = $(this);
        var id = parseInt($ta.attr('data-id'), 10);
        if (!id) return;
        $.ajax({
            url: '/Car/UpdateStatus',
            type: 'post',
            data: { id: id, status: 0, type: 13, Note: $ta.val() },
            success: function (result) {
                if (result.status == 0) _msgalert.success(result.msg);
                else _msgalert.error(result.msg);
            }
        });
    });
});
var _Weighed_Input = {
    init: function () {
        _Weighed_Input.ListWeighedInput();
        _Weighed_Input.ListWeighedInput_Da_SL();
    },
    UpdateGoodsType: function (id, val, $sel) {
        $.ajax({
            url: '/Car/UpdateStatus',
            type: 'post',
            data: { id: id, status: parseInt(val, 10), type: 14 },
            success: function (result) {
                if (result.status == 0) {
                    _msgalert.success(result.msg);
                    var $tr = $sel && $sel.length ? $sel.closest('tr') : $('.CartoFactory_' + id);
                    $tr.attr('data-goods-type', val);
                    $sel.data('prev-goods-type', val);
                } else {
                    _msgalert.error(result.msg);
                    if ($sel && $sel.data('prev-goods-type') != null) {
                        $sel.val($sel.data('prev-goods-type'));
                    }
                }
            },
            error: function () {
                if ($sel && $sel.data('prev-goods-type') != null) {
                    $sel.val($sel.data('prev-goods-type'));
                }
            }
        });
    },
    ParseViDecimal: function (text) {
        var s = String(text || '').trim();
        if (!s) return 0;
        // Format hàng nghìn en-US (1,510) hoặc vi-VN (1.510,5)
        if (s.indexOf(',') >= 0 && s.indexOf('.') >= 0) {
            if (s.lastIndexOf(',') > s.lastIndexOf('.')) {
                s = s.replace(/\./g, '').replace(',', '.');
            } else {
                s = s.replace(/,/g, '');
            }
        } else if (s.indexOf(',') >= 0) {
            // Chỉ có dấu phẩy → coi là hàng nghìn (1,510)
            s = s.replace(/,/g, '');
        } else {
            s = s.replace(/\./g, '');
        }
        var n = parseFloat(s);
        return isNaN(n) || n < 0 ? 0 : n;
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
        _Weighed_Input.ApplyFilter('#Weighed_Input_Chua_SL', '#input_weighed_filter', '#goods_filter_shared');
        _Weighed_Input.ApplyFilter('#Weighed_Input_Da_SL', '#input_weighed_filter', '#goods_filter_shared');
        _Weighed_Input.RefreshRowsToggle('pending');
        _Weighed_Input.SyncProcessedToggleLabel();
    },
    CountProcessedRows: function () {
        return $('#Weighed_Input_Da_SL tbody tr').not('.wi-filter-hide').length;
    },
    SyncProcessedToggleLabel: function () {
        var $btn = $('#wi_processed_section .js-wi-processed-toggle');
        if (!$btn.length) return;
        var n = _Weighed_Input.CountProcessedRows();
        if (n <= 0) {
            $btn.hide();
            return;
        }
        $btn.show();
        var expanded = $btn.attr('aria-expanded') === 'true';
        $btn.text(expanded ? ('Thu gọn [' + n + '] xe') : ('Xem thêm [' + n + '] xe'));
    },
    ListWeighedInput: function () {
        var model = {
            VehicleNumber: "",
            PhoneNumber: "", 
            VehicleStatus: 0,
            LoadType: null,
            VehicleWeighingType: 0,
            VehicleTroughStatus: null,
            TroughType: null,
            VehicleWeighingStatus: null,
            LoadingStatus: 0,
            VehicleWeighedstatus: null,
            type: 0,
        }
        $.ajax({
            url: "/Car/ListWeighedInput",
            type: "post",
            data: { SearchModel: model },
            success: function (result) {
                $('#imgLoading').hide();
                // Giữ trạng thái Xem thêm / Thu gọn — không ép collapse khi reload (OBD / SignalR)
                var pendingExpanded = $('#wi_pending_section .js-wi-pending-toggle').attr('aria-expanded') === 'true';
                $('#Weighed_Input_Chua_SL').html(result);
                _Weighed_Input.RestoreRowsToggle('pending', pendingExpanded);
                _Weighed_Input.ApplySharedFilter();
            },
            error: function (XMLHttpRequest, textStatus, errorThrown) {
                console.log("Status: " + textStatus);
            }
        });
    },
    ListWeighedInput_Da_SL: function () {
        var model = {
            VehicleNumber: "",
            PhoneNumber: "",
            VehicleStatus: 0,
            LoadType: null,
            VehicleWeighingType: 0,
            VehicleTroughStatus: null,
            TroughType: null,
            VehicleWeighingStatus: null,
            LoadingStatus: 0,
            VehicleWeighedstatus: 0,
            type: 1,
        }
        $.ajax({
            url: "/Car/ListWeighedInput",
            type: "post",
            data: { SearchModel: model },
            success: function (result) {
                $('#imgLoading').hide();
                // Giữ trạng thái Đã xử lý (Xem thêm / Thu gọn) — không ép collapse khi reload
                var processedExpanded = $('#wi_processed_section .js-wi-processed-toggle').attr('aria-expanded') === 'true';
                $('#Weighed_Input_Da_SL').html(result);
                _Weighed_Input.RestoreProcessedToggle(processedExpanded);
                _Weighed_Input.ApplySharedFilter();
            },
            error: function (XMLHttpRequest, textStatus, errorThrown) {
                console.log("Status: " + textStatus);
            }
        });
    },
    CountPendingRows: function () {
        return $('#Weighed_Input_Chua_SL tbody tr').not('.wi-filter-hide').length;
    },
    SyncPendingToggleLabel: function () {
        var $btn = $('#wi_pending_section .js-wi-pending-toggle');
        if (!$btn.length) return;
        var n = _Weighed_Input.CountPendingRows();
        var hidden = Math.max(0, n - 5); // số xe ngoài 5 dòng đang hiện
        var expanded = $btn.attr('aria-expanded') === 'true';
        $btn.text(expanded ? ('Thu gọn [' + hidden + '] xe') : ('Xem thêm [' + hidden + '] xe'));
    },
    /** Khôi phục trạng thái expand/collapse chờ xử lý (5 dòng) */
    RestoreRowsToggle: function (sectionKey, expanded) {
        if (sectionKey !== 'pending') {
            _Weighed_Input.RestoreProcessedToggle(expanded);
            return;
        }
        var $section = $('#wi_pending_section');
        var $btn = $section.find('.js-wi-pending-toggle');
        if (expanded) {
            $section.removeClass('is-wi-rows-collapsed');
            $btn.attr('aria-expanded', 'true');
        } else {
            $section.addClass('is-wi-rows-collapsed');
            $btn.attr('aria-expanded', 'false');
        }
    },
    RestoreProcessedToggle: function (expanded) {
        var $section = $('#wi_processed_section');
        var $btn = $section.find('.js-wi-processed-toggle');
        if (expanded) {
            $section.removeClass('is-processed-collapsed');
            $btn.attr('aria-expanded', 'true');
        } else {
            $section.addClass('is-processed-collapsed');
            $btn.attr('aria-expanded', 'false');
        }
        _Weighed_Input.SyncProcessedToggleLabel();
    },
    /** Đánh dấu dòng > 5 (chờ xử lý) khi section đang thu gọn */
    MarkOverflowRows: function (sectionKey) {
        if (sectionKey !== 'pending') return;
        var tableSel = '#Weighed_Input_Chua_SL';
        var $section = $('#wi_pending_section');
        var collapsed = $section.hasClass('is-wi-rows-collapsed');
        var visibleIdx = 0;
        $(tableSel).find('tbody tr').each(function () {
            var $tr = $(this);
            $tr.removeClass('wi-row-overflow');
            if ($tr.hasClass('wi-filter-hide')) return;
            visibleIdx++;
            if (collapsed && visibleIdx > 5) $tr.addClass('wi-row-overflow');
        });
    },
    /** Chờ xử lý >5 bản ghi: hiện nút giữa dưới table; giữ trạng thái user đã chọn (kể cả realtime) */
    RefreshRowsToggle: function (sectionKey) {
        if (sectionKey !== 'pending') return;
        var $section = $('#wi_pending_section');
        var $footer = $('#wi_pending_footer');
        var $btn = $section.find('.js-wi-pending-toggle');
        var rowCount = _Weighed_Input.CountPendingRows();
        if (rowCount > 5) {
            $footer.show();
            $btn.show();
            var expanded = $btn.attr('aria-expanded') === 'true';
            if (expanded) $section.removeClass('is-wi-rows-collapsed');
            else $section.addClass('is-wi-rows-collapsed');
            _Weighed_Input.MarkOverflowRows('pending');
            _Weighed_Input.SyncPendingToggleLabel();
        } else {
            $footer.hide();
            $btn.hide();
            $('#Weighed_Input_Chua_SL tbody tr').removeClass('wi-row-overflow');
            // ≤5: không còn nút — reset về collapsed mặc định cho lần vượt 5 sau
            if ($btn.attr('aria-expanded') !== 'true') {
                $section.addClass('is-wi-rows-collapsed');
                $btn.attr('aria-expanded', 'false');
            }
            _Weighed_Input.SyncPendingToggleLabel();
        }
    },
    RefreshProcessedToggle: function () {
        // Đã xử lý: không theo rule >5 — chỉ theo nút cạnh label
    },
    UpdateStatus: function (id, status, type) {
        var status_type = 0
        $.ajax({
            url: "/Car/UpdateStatus",
            type: "post",
            data: { id: id, status: status, type: type },
            success: function (result) {
                status_type = result.status;
                if (result.status == 0) {
                    _msgalert.success(result.msg)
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
    UpdateVehicleWeightIn: function (id, vehicleWeightIn, element) {
        var status_type = 0
        $.ajax({
            url: "/Car/UpdateVehicleWeightIn",
            type: "post",
            data: { id: id, VehicleWeightIn: vehicleWeightIn },
            success: function (result) {
                status_type = result.status;
                if (result.status == 0) {
                    _msgalert.success(result.msg)
                    if (element) {
                        element.attr('data-original', element.val());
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
    AddOrUpdateVehicleNumber: function (id) {
        $('#magnific-popup-small').data('edit-kind', 'plate').data('edit-id', id).data('edit-source', 'weighed');
        _magnific.OpenSmallPopup('Cập nhật biển số xe', '/Car/AddOrUpdateVehicleNumber', { id: id });
    },
    _editPlateIconHtml: function (id) {
        return '<a class="cursor-pointer js-edit-plate" style="margin-left:8px;" onclick="_Weighed_Input.AddOrUpdateVehicleNumber(' + id + ')" title="Chỉnh sửa biển số xe"><i class="icon-edit"></i></a>';
    },
    _setPlateSaving: function (id, saving) {
        var $row = $('.CartoFactory_' + id);
        if (!$row.length) return;
        var $edit = $row.find('.js-edit-plate, .cell-save-spin').first();
        if (saving) {
            if ($edit.hasClass('cell-save-spin')) return;
            $edit.replaceWith('<span class="cell-save-spin" title="Đang lưu..."></span>');
        } else {
            $row.find('.cell-save-spin').replaceWith(_Weighed_Input._editPlateIconHtml(id));
        }
    },
    _applyPlateUpdate: function (id, value) {
        var $row = $('.CartoFactory_' + id);
        if (!$row.length) return;
        var plate = value || '';
        $row.attr('data-plate', plate);
        var $t = $row.find('.js-plate-text');
        if ($t.length) $t.text(plate);
    },
    SaveVehicleNumber: function () {
        var $box = $('#magnific-popup-small');
        if ($box.data('edit-source') !== 'weighed') return;
        var id = $box.find('#Id').val() || $box.data('edit-id') || $('#Id').val();
        var VehicleNumber = $box.find('#VehicleNumber').val();
        if (!id) {
            _msgalert.error('Không xác định được bản ghi');
            return;
        }
        try { $.magnificPopup.close(); } catch (e) { }
        _Weighed_Input._setPlateSaving(id, true);
        $.ajax({
            url: "/Car/UpdateName",
            type: "post",
            data: { id: id, name: null, VehicleNumber: VehicleNumber },
            success: function (result) {
                if (result.status == 0) {
                    var val = result.data && result.data.vehicleNumber != null ? result.data.vehicleNumber : VehicleNumber;
                    _Weighed_Input._applyPlateUpdate(id, val);
                    _msgalert.success(result.msg || 'Cập nhật thành công');
                    // Đổi biển → TT đăng kiểm / K có thể đổi: reload cả 2 bảng
                    _Weighed_Input.ListWeighedInput();
                    _Weighed_Input.ListWeighedInput_Da_SL();
                } else {
                    _msgalert.error(result.msg || 'Cập nhật không thành công');
                }
                _Weighed_Input._setPlateSaving(id, false);
            },
            error: function () {
                _Weighed_Input._setPlateSaving(id, false);
                _msgalert.error('Không gọi được API cập nhật, vui lòng thử lại');
            }
        });
    },
}