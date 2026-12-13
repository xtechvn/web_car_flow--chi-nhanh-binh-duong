$(document).ready(function () {
    _cartofactory.init();
    var input_chua_xu_ly = document.getElementById("input_chua_xu_ly");
    input_chua_xu_ly.addEventListener("keypress", function (event) {
        // If the user presses the "Enter" key on the keyboard
        if (event.key === "Enter") {
            // Cancel the default action, if needed
            event.preventDefault();
            // Trigger the button element with a click
            _cartofactory.ListCartoFactory();
        }
    });
    input_chua_xu_ly.addEventListener("keyup", function (event) {
        _cartofactory.ListCartoFactory();
    });
    var input_da_xu_ly = document.getElementById("input_da_xu_ly");
    input_da_xu_ly.addEventListener("keypress", function (event) {
        // If the user presses the "Enter" key on the keyboard
        if (event.key === "Enter") {
            // Cancel the default action, if needed
            event.preventDefault();
            // Trigger the button element with a click
            _cartofactory.ListCartoFactory_Da_SL();
        }
    });
    input_da_xu_ly.addEventListener("keyup", function (event) {
        // Kích hoạt hàm khi giá trị thay đổi và người dùng thoát khỏi input
        _cartofactory.ListCartoFactory_Da_SL();
    });

    // #10: đã xử lý vẫn lưu được ghi chú BV (ProtectNotes)
    $(document).on('blur', 'textarea.BV_Note', function () {
        var $ta = $(this);
        var $row = $ta.closest('tr');
        var match = ($row.attr('class') || '').match(/CartoFactory_(\d+)/);
        if (!match) return;
        $.ajax({
            url: '/Car/UpdateStatus',
            type: 'post',
            data: { id: match[1], status: 0, type: 18, Note: $ta.val() },
            success: function (result) {
                if (result.status == 0) _msgalert.success(result.msg);
                else _msgalert.error(result.msg);
            }
        });
    });

    // #39: phân loại hàng bao / xá trên danh sách xe đăng ký
    $(document).on('focus', '.CF_GoodsType', function () {
        $(this).data('prev-goods-type', $(this).val());
    });
    $(document).on('change', '.CF_GoodsType', function () {
        var $sel = $(this);
        var id = parseInt($sel.data('id'), 10);
        var val = $sel.val();
        if (!id) return;
        if (val === '' || val === null) {
            // Giữ "Blank" (null) — SP không clear được bằng ISNULL
            return;
        }
        _cartofactory.UpdateGoodsType(id, parseInt(val, 10), $sel);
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
            var bv_Note = $row.find(".BV_Note").val();
            const cls = $active.attr('class').split(/\s+/)
                .filter(c => c !== 'active')[0] || '';

            var type = $currentBtn.attr('data-type');
            if (type == '1') {
                _cartofactory.UpdateStatus(id_row, val_TT, 10);
                $currentBtn
                    .text(text)
                    .removeClass(function (_, old) {
                        return (old.match(/(^|\s)status-\S+/g) || []).join(' ');
                    })
                    .addClass(cls);
            } else {
                var Status_type = _cartofactory.UpdateStatus(id_row, val_TT, 1, bv_Note);
                if (Status_type == 0) {
                    $currentBtn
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
        .withAutomaticReconnect([ 2000, 5000, 10000])
        .build();
    connection.start()
        .then(() => console.log("✅ SignalR connected"))
        .catch(err => console.error(err));
    if (typeof _inspectionRealtime !== 'undefined') _inspectionRealtime.bind(connection);
    const AllCode = [
        { Description: "Blank", CodeValue: "1" },
        { Description: "Đã đến nhà máy", CodeValue: "0" },
        { Description: "Xe rác", CodeValue: "2" },
        // Add more objects as needed
    ];
    const AllCode2 = [
        { Description: "Blank", CodeValue: "1" },
        { Description: "Đã xử lý", CodeValue: "0" },
        // Add more objects as needed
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
    const jsonString = JSON.stringify(options);
    const jsonString2 = JSON.stringify(options2);

    function goodsTypeLabel(item) {
        var g = item.goodsType != null ? item.goodsType : item.GoodsType;
        if (g === 1 || g === '1') return 'Hàng xá';
        if (g === 0 || g === '0') return 'Hàng bao';
        return 'Blank';
    }
    function goodsTypeSelectHtml(item) {
        var g = item.goodsType != null ? item.goodsType : item.GoodsType;
        var id = item.id != null ? item.id : item.Id;
        var emptySel = (g === null || g === undefined || g === '') ? ' selected' : '';
        var bagSel = (g === 0 || g === '0') ? ' selected' : '';
        var bulkSel = (g === 1 || g === '1') ? ' selected' : '';
        return '<select class="goods-type-select CF_GoodsType" data-id="' + id + '" title="Phân loại hàng">'
            + '<option value=""' + emptySel + '>Blank</option>'
            + '<option value="0"' + bagSel + '>Hàng bao</option>'
            + '<option value="1"' + bulkSel + '>Hàng xá</option>'
            + '</select>';
    }
    // Hàm render row
    function renderRow(item) {
        var date = new Date(item.registerDateOnline);
        let formatted = (typeof cmsFmtDateTime === 'function') ? cmsFmtDateTime(date) : (
            String(date.getHours()).padStart(2, '0') + ":" +
            String(date.getMinutes()).padStart(2, '0') + " " +
            String(date.getDate()).padStart(2, '0') + "/" +
            String(date.getMonth() + 1).padStart(2, '0') + "/" +
            date.getFullYear());
        var html_tt = ``;
        switch (item.trangThai) {
            case 1:
                html_tt ='<span class="badge badge-warning">Chưa có</span>'
                break;
            case 2:
                html_tt = `<span class="badge badge-success">Còn hạn</span>`
                break;
            case 3:
                html_tt = `<span class="badge badge-warning">Sắp hết hạn</span>`
                break;
            case 4:
                html_tt ='<span class="badge badge-danger">Hết hạn</span>'
                break;

        }
        // #3: bút sửa biển số + mã KH (giống B2)
        return `
        <tr class="CartoFactory_${item.id}" data-queue="${formatted}" data-stt="${item.recordNumber != null ? item.recordNumber : 0}" data-plate="${item.vehicleNumber || ''}">
            <td class="pin pin-stt">${item.recordNumber}</td>
            <td class="pin pin-time">${formatted}</td>
            <td class="pin pin-plate td-plate em-plate">
                <b class="js-plate-text">${item.vehicleNumber || ''}</b>
                <a class="cursor-pointer js-edit-plate" style="margin-left:8px;" onclick="_cartofactory.AddOrUpdateVehicleNumber(${item.id})" title="Chỉnh sửa biển số xe">
                    <i class="icon-edit"></i>
                </a>
            </td>
            <td class="name-td text-left">
                <div style="display:flex;align-items:flex-start;gap:8px;">
                    <div class="js-customer-text" style="white-space: pre-line;flex:1;" title="${item.customerName || ''}">${item.customerName || ''}</div>
                    <a class="cursor-pointer js-edit-customer" onclick="_cartofactory.AddOrUpdateNamePopup(${item.id})" title="Chỉnh sửa khách hàng">
                        <i class="icon-edit"></i>
                    </a>
                </div>
            </td>
            <td>
                <div>${item.driverName}</div>
                <div>${item.phoneNumber}</div>
            </td>
            <td>${item.vehicleLoad}</td>
            <td>${item.licenseNumber == null ? '' : item.licenseNumber}</td>
            <td><textarea class="BV_Note" name="BV_Note">${item.protectNotes == null ? '' : item.protectNotes}</textarea></td>
            <td class="js-insp-status-cell"><span class="js-insp-status">${html_tt}</span></td>
            <td>
                <div class="status-dropdown">
                    <button class="dropdown-toggle " data-options='${jsonString}'>${item.vehicleStatusName}</button>
                </div>
            </td>
            <td>${goodsTypeSelectHtml(item)}</td>
        </tr>`;
    }

    function renderRow2(item) {
        var html_tt = ``;
        switch (item.trangThai) {
            case 1:
                html_tt = '<span class="badge badge-warning">Chưa có</span>'
                break;
            case 2:
                html_tt = `<span class="badge badge-success">Còn hạn</span>`
                break;
            case 3:
                html_tt = `<span class="badge badge-warning">Sắp hết hạn</span>`
                break;
            case 4:
                html_tt = '<span class="badge badge-danger">Hết hạn</span>'
                break;

        }
        var vehicleId = item.id != null ? item.id : (item.bookingid != null ? item.bookingid : '');
        // Đồng bộ icon sửa biển/KH với renderRow + ListCartoFactory.cshtml (xe mới realtime trước đây thiếu)
        var plateEdit = vehicleId
            ? `<a class="cursor-pointer js-edit-plate" style="margin-left:8px;" onclick="_cartofactory.AddOrUpdateVehicleNumber(${vehicleId})" title="Chỉnh sửa biển số xe"><i class="icon-edit"></i></a>`
            : '';
        var customerEdit = vehicleId
            ? `<a class="cursor-pointer js-edit-customer" onclick="_cartofactory.AddOrUpdateNamePopup(${vehicleId})" title="Chỉnh sửa khách hàng"><i class="icon-edit"></i></a>`
            : '';
        return `
        <tr class="CartoFactory_${vehicleId}" data-queue="${item.createTime}" data-stt="${item.queueNumber != null ? item.queueNumber : 0}" data-plate="${item.plateNumber || ''}">
            <td class="pin pin-stt">${item.queueNumber}</td>
            <td class="pin pin-time">${item.createTime}</td>
            <td class="pin pin-plate td-plate em-plate">
                <b class="js-plate-text">${item.plateNumber || ''}</b>
                ${plateEdit}
            </td>
            <td class="name-td text-left">
                <div style="display:flex;align-items:flex-start;gap:8px;">
                    <div class="js-customer-text" style="white-space: pre-line;flex:1;" title="${item.name || ''}">${item.name || ''}</div>
                    ${customerEdit}
                </div>
            </td>
            <td>
                <div>${item.gplx}</div>
                <div>${item.phoneNumber}</div>
            </td>
            <td>${item.referee}</td>
            <td>${item.camp == null ? '' : item.camp}</td>
            <td><textarea class="BV_Note" name="BV_Note"></textarea></td>
            <td class="js-insp-status-cell"><span class="js-insp-status">${html_tt}</span></td>
            <td>
                <div class="status-dropdown">
                    <button class="dropdown-toggle " data-options='${jsonString}'>Blank</button>
                </div>
            </td>
            <td>${goodsTypeSelectHtml({ id: vehicleId, goodsType: item.goodsType != null ? item.goodsType : item.GoodsType })}</td>
        </tr>`;
    }
    function renderRow3(item) {
        var date = new Date(item.vehicleArrivalDate);
        let formatted = (typeof cmsFmtDateTime === 'function') ? cmsFmtDateTime(date) : (
            String(date.getHours()).padStart(2, '0') + ":" +
            String(date.getMinutes()).padStart(2, '0') + " " +
            String(date.getDate()).padStart(2, '0') + "/" +
            String(date.getMonth() + 1).padStart(2, '0') + "/" +
            date.getFullYear());
        var html_tt = ``;
        switch (item.trangThai) {
            case 1:
                html_tt = '<span class="badge badge-warning">Chưa có</span>'
                break;
            case 2:
                html_tt = `<span class="badge badge-success">Còn hạn</span>`
                break;
            case 3:
                html_tt = `<span class="badge badge-warning">Sắp hết hạn</span>`
                break;
            case 4:
                html_tt = '<span class="badge badge-danger">Hết hạn</span>'
                break;

        }
        return `
        <tr class="CartoFactory_${item.id}" data-queue="${formatted}" data-plate="${item.vehicleNumber || ''}">
            <td class="pin pin-stt">${item.recordNumber}</td>
            <td class="pin pin-time">${formatted}</td>
            <td class="pin pin-plate em-plate"><b class="js-plate-text">${item.vehicleNumber}</b></td>
            <td class="name-td text-left">
                <div style="white-space: pre-line;">${item.customerName}</div>
            </td>
            <td>
                <div>${item.driverName}</div>
                <div>${item.phoneNumber}</div>
            </td>
            <td>${item.vehicleLoad}</td>
            <td>${item.licenseNumber == null ? '' : item.licenseNumber}</td>
            <td><textarea class="BV_Note" name="BV_Note">${item.protectNotes == null ? '' : item.protectNotes}</textarea></td>
            <td class="js-insp-status-cell"><span class="js-insp-status">${html_tt}</span></td>
            <td>
                <div class="status-dropdown">
                    <button class="dropdown-toggle " data-options='${jsonString}'>${item.vehicleStatusName}</button>
                </div>
            </td>
            <td>${goodsTypeLabel(item)}</td>
        </tr>`;
    }
    // Hàm sắp xếp lại tbody theo QueueNumber tăng dần
    function sortTable_Da_SL() {
        const tbody = document.getElementById("dataBody-1");
        const rows = Array.from(tbody.querySelectorAll("tr"));

        rows.sort((a, b) => {
            const timeA = parseDateTime(a.dataset.queue);
            const timeB = parseDateTime(b.dataset.queue);
            return timeA - timeB;
        });

        tbody.innerHTML = "";
        rows.forEach(r => tbody.appendChild(r));
    }
    function sortTable() {
        const tbody = document.getElementById("dataBody-0");
        if (!tbody) return;
        const rows = Array.from(tbody.querySelectorAll("tr"));

        // STT tăng dần — đăng ký mới (STT lớn) xuống dưới cùng
        rows.sort((a, b) => {
            var sttCellA = a.querySelector('.pin-stt');
            var sttCellB = b.querySelector('.pin-stt');
            const sttA = parseInt(a.dataset.stt || (sttCellA ? sttCellA.textContent : '0') || '0', 10) || 0;
            const sttB = parseInt(b.dataset.stt || (sttCellB ? sttCellB.textContent : '0') || '0', 10) || 0;
            if (sttA !== sttB) return sttA - sttB;
            const timeA = parseDateTime(a.dataset.queue);
            const timeB = parseDateTime(b.dataset.queue);
            return timeA - timeB;
        });

        tbody.innerHTML = "";
        rows.forEach(r => tbody.appendChild(r));
    }

    // Nhận data mới từ server
    connection.off("ListCartoFactory_Da_SL");
    connection.on("ListCartoFactory_Da_SL", function (item) {
        const tbody = document.getElementById("dataBody-1");
        $('.CartoFactory_' + item.id).remove();
        tbody.insertAdjacentHTML("beforeend", renderRow3(item));
        sortTable_Da_SL(); // sắp xếp lại ngay khi thêm
    });
    connection.off("ListCartoFactory");
    connection.on("ListCartoFactory", function (item) {
        const tbody = document.getElementById("dataBody-0");
        $('.CartoFactory_' + item.id).remove();
        tbody.insertAdjacentHTML("beforeend", renderRow(item));
        sortTable(); // sắp xếp lại ngay khi thêm
    });
    connection.off("ListCartoFactory_rac");
    connection.on("ListCartoFactory_rac", function (item) {
        const tbody = document.getElementById("dataBody-2");
        $('.CartoFactory_' + item.id).remove();
        tbody.insertAdjacentHTML("beforeend", renderRow(item));
        sortTable(); // sắp xếp lại ngay khi thêm
    });
    // FE đăng ký mới → B1 Chưa xử lý: append realtime (không F5)
    connection.off("ReceiveRegistration");
    connection.on("ReceiveRegistration", function (item) {
        // Sau cut-off hôm nay → không hiện trên CartoFactory (chỉ hiện từ 00:00 ngày sau qua SQL)
        if (isRegistrationAfterCutoff(item)) {
            return;
        }
        const tbody = document.getElementById("dataBody-0");
        if (!tbody) return;
        if (item.id) {
            $('.CartoFactory_' + item.id).remove();
        }
        tbody.insertAdjacentHTML("beforeend", renderRow2(item));
        sortTable();
    });

    function isRegistrationAfterCutoff(item) {
        try {
            var cutoff = (window.CART_CUTOFF_TIME || '17:55').split(':');
            var ch = parseInt(cutoff[0], 10) || 17;
            var cm = parseInt(cutoff[1], 10) || 55;
            var now = new Date();
            var cutoffToday = new Date(now.getFullYear(), now.getMonth(), now.getDate(), ch, cm, 0);
            var reg = null;
            if (item.registrationTime) {
                reg = new Date(item.registrationTime);
            } else if (item.createTime) {
                // "HH:mm dd/MM/yyyy"
                var p = String(item.createTime).trim().split(/[\s/:]+/);
                if (p.length >= 5) {
                    reg = new Date(parseInt(p[4], 10), parseInt(p[3], 10) - 1, parseInt(p[2], 10), parseInt(p[0], 10), parseInt(p[1], 10), 0);
                }
            }
            if (!reg || isNaN(reg.getTime())) return false;
            return reg >= cutoffToday;
        } catch (e) {
            return false;
        }
    }
    connection.off("ListProcessingIsLoading_Da_SL");
    connection.on("ListProcessingIsLoading_Da_SL", function (item) {
        $('.CartoFactory_' + item.id).remove();
    });
    connection.off("ListProcessingIsLoading");
    connection.on("ListProcessingIsLoading", function (item) {
        const tbody = document.getElementById("dataBody-1");
        tbody.insertAdjacentHTML("beforeend", renderRow3(item));
        sortTable_Da_SL(); // sắp xếp lại ngay khi thêm
    });
    //connection.off("ProcessingIsLoading_khoa");
    //connection.on("ProcessingIsLoading_khoa", function (item) {
    //    const tbody = document.getElementById("dataBody-0");
    //    $('.CartoFactory_' + item.id).remove();
    //    tbody.insertAdjacentHTML("beforeend", renderRow(item));
    //    sortTable(); // sắp xếp lại ngay khi thêm
    //});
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
    // 🕵️ Lắng nghe scroll trên toàn bộ trang để đóng menu (tránh bị lệch)
    window.addEventListener('scroll', function () {
        closeMenu();
    }, true);

    // Đóng menu khi click ra ngoài
    $(document).on('click', function () {
        closeMenu();
    });

    function closeMenu() {
        if ($menu) {
            $menu.remove();
            $menu = null;
            $currentBtn = null;
        }
    }
});
var _cartofactory = {

    init: function () {
        _cartofactory.ListCartoFactory();
        _cartofactory.ListCartoFactory_Da_SL();
        _cartofactory.ListCartoFactory_rac();
        // Popup sửa biển số / tên KH — không dùng onclick inline (dễ lỗi khi load AJAX)
        $(document).off('click.quickEditSave').on('click.quickEditSave', '.js-quick-edit-save', function (e) {
            e.preventDefault();
            e.stopPropagation();
            _cartofactory.AddOrUpdateName();
        });
    },
    ListCartoFactory: function () {
        var model = {
            VehicleNumber: $('#input_chua_xu_ly').val() != undefined && $('#input_chua_xu_ly').val() != "" ? $('#input_chua_xu_ly').val().trim() : "",
            PhoneNumber: $('#input_chua_xu_ly').val() != undefined && $('#input_chua_xu_ly').val() != "" ? $('#input_chua_xu_ly').val().trim() : "",
            VehicleStatus: null,
            LoadType: null,
            VehicleWeighingType: null,
            VehicleTroughStatus: null,
            TroughType: null,
            VehicleWeighingStatus: null,
            type: 0,
        }
        $.ajax({
            url: "/Car/ListCartoFactory",
            type: "post",
            data: { SearchModel: model },
            success: function (result) {
                $('#imgLoading').hide();
                $('#data_chua_xu_ly').html(result);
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
            VehicleWeighingType: null,
            VehicleTroughStatus: null,
            TroughType: null,
            VehicleWeighingStatus: null,
            type: 1,
        }
        $.ajax({
            url: "/Car/ListCartoFactory",
            type: "post",
            data: { SearchModel: model },
            success: function (result) {
                $('#imgLoading').hide();
                $('#data_da_xu_ly').html(result);
            },
            error: function (XMLHttpRequest, textStatus, errorThrown) {
                console.log("Status: " + textStatus);
            }
        });
    },
    ListCartoFactory_rac: function () {
        var model = {
            VehicleNumber:  "",
            PhoneNumber:  "",
            VehicleStatus: 2,
            LoadType: null,
            VehicleWeighingType: null,
            VehicleTroughStatus: null,
            TroughType: null,
            VehicleWeighingStatus: null,
            type: 2,
        }
        $.ajax({
            url: "/Car/ListCartoFactory",
            type: "post",
            data: { SearchModel: model },
            success: function (result) {
                $('#imgLoading').hide();
                $('#data_rac').html(result);
            },
            error: function (XMLHttpRequest, textStatus, errorThrown) {
                console.log("Status: " + textStatus);
            }
        });
    },
    OpenPopup: function (id) {
        let title = 'Cập nhật trạng thái';
        let url = '/Car/OpenPopup';
        let param = {
            id: id,
            type: 1
        };

        _magnific.OpenSmallPopup(title, url, param);

    },
    _editIconHtml: function (kind, id) {
        if (kind === 'plate') {
            return '<a class="cursor-pointer js-edit-plate" style="margin-left:8px;" onclick="_cartofactory.AddOrUpdateVehicleNumber(' + id + ')" title="Chỉnh sửa biển số xe"><i class="icon-edit"></i></a>';
        }
        return '<a class="cursor-pointer js-edit-customer" onclick="_cartofactory.AddOrUpdateNamePopup(' + id + ')" title="Chỉnh sửa khách hàng"><i class="icon-edit"></i></a>';
    },
    _setCellSaving: function (id, kind, saving) {
        var $row = $('.CartoFactory_' + id);
        if (!$row.length) return;
        if (kind === 'plate') {
            var $edit = $row.find('.js-edit-plate, .td-plate .cell-save-spin').first();
            if (saving) {
                if ($edit.hasClass('cell-save-spin')) return;
                $edit.replaceWith('<span class="cell-save-spin" title="Đang lưu..."></span>');
            } else {
                $row.find('.td-plate .cell-save-spin').replaceWith(_cartofactory._editIconHtml('plate', id));
            }
            return;
        }
        var $cedit = $row.find('.js-edit-customer, .name-td .cell-save-spin').first();
        if (saving) {
            if ($cedit.hasClass('cell-save-spin')) return;
            $cedit.replaceWith('<span class="cell-save-spin" title="Đang lưu..."></span>');
        } else {
            $row.find('.name-td .cell-save-spin').replaceWith(_cartofactory._editIconHtml('customer', id));
        }
    },
    _applyCellUpdate: function (id, kind, value) {
        var $row = $('.CartoFactory_' + id);
        if (!$row.length) return;
        if (kind === 'plate') {
            $row.find('.js-plate-text').text(value || '');
            return;
        }
        $row.find('.js-customer-text').text(value || '').attr('title', value || '');
    },
    AddOrUpdateName: function () {
        var $box = $('#magnific-popup-small');
        var id = $box.find('#Id').val() || $box.data('edit-id') || $('#Id').val();
        var kind = $box.data('edit-kind') || ($box.find('#VehicleNumber').length ? 'plate' : 'customer');
        var $name = $box.find('#CustomerName');
        var $plate = $box.find('#VehicleNumber');
        var name = $name.length ? $name.val() : null;
        var VehicleNumber = $plate.length ? $plate.val() : null;
        if (!id) {
            _msgalert.error('Không xác định được bản ghi');
            return;
        }
        try { $.magnificPopup.close(); } catch (e) { }
        _cartofactory._setCellSaving(id, kind, true);
        $.ajax({
            url: "/Car/UpdateName",
            type: "post",
            data: { id: id, name: name, VehicleNumber: VehicleNumber },
            success: function (result) {
                if (result.status == 0) {
                    var val = kind === 'plate'
                        ? (result.data && result.data.vehicleNumber != null ? result.data.vehicleNumber : VehicleNumber)
                        : (result.data && result.data.customerName != null ? result.data.customerName : name);
                    _cartofactory._applyCellUpdate(id, kind, val);
                    _msgalert.success(result.msg || 'Cập nhật thành công');
                } else {
                    _msgalert.error(result.msg || 'Cập nhật không thành công');
                }
                _cartofactory._setCellSaving(id, kind, false);
            },
            error: function () {
                _cartofactory._setCellSaving(id, kind, false);
                _msgalert.error('Không gọi được API cập nhật, vui lòng thử lại');
            }
        });
    },
    AddOrUpdateNamePopup: function (id) {
        $('#magnific-popup-small').data('edit-kind', 'customer').data('edit-id', id);
        _magnific.OpenSmallPopup('Cập nhật thông tin khách hàng', '/Car/AddOrUpdateNamePopup', { id: id });
    },
    AddOrUpdateVehicleNumber: function (id) {
        $('#magnific-popup-small').data('edit-kind', 'plate').data('edit-id', id);
        _magnific.OpenSmallPopup('Cập nhật biển số xe', '/Car/AddOrUpdateVehicleNumber', { id: id });
    },
    UpdateGoodsType: function (id, val, $sel) {
        $.ajax({
            url: '/Car/UpdateStatus',
            type: 'post',
            data: { id: id, status: val, type: 14 },
            success: function (result) {
                if (result.status == 0) {
                    _msgalert.success(result.msg);
                    _cartofactory.ListCartoFactory();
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
    UpdateStatus: function (id, status, type, Note) {
       var status_type=0
        $.ajax({
            url: "/Car/UpdateStatus",
            type: "post",
            data: { id: id, status: status, type: type, weight: 0, Note: Note },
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
    Export: function () {
        $('#btnExport').prop('disabled', true);
       
        _global_function.AddLoading()
        $.ajax({
            url: "/Car/ExportExcel",
            type: "Post",
            data: {},
            success: function (result) {
                _global_function.RemoveLoading()
                $('#btnExport').prop('disabled', false);
                if (result.isSuccess) {
                    _msgalert.success(result.message);
                    window.location.href = result.path;
                } else {
                    _msgalert.error(result.message);
                }
                $('#icon-export').removeClass('fa-spinner fa-pulse');
                $('#icon-export').addClass('fa-file-excel-o');
            }
        });
    },
}